package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// The REST read path behind [GHProjectsConfig.Query].

type ghProjectsRESTField struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type ghProjectsRESTItem struct {
	NodeID      string `json:"node_id"`
	ContentType string `json:"content_type"`
	CreatedAt   string `json:"created_at"`
	UpdatedAt   string `json:"updated_at"`
	Content     *struct {
		NodeID     string `json:"node_id"`
		Number     int    `json:"number"`
		Title      string `json:"title"`
		Body       string `json:"body"`
		State      string `json:"state"`
		CreatedAt  string `json:"created_at"`
		UpdatedAt  string `json:"updated_at"`
		ClosedAt   string `json:"closed_at"`
		Repository *struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
		Assignees []struct {
			Login string `json:"login"`
		} `json:"assignees"`
		Labels []struct {
			Name string `json:"name"`
		} `json:"labels"`
	} `json:"content"`
	Fields []struct {
		Name string `json:"name"`
		// The shape of value depends on the field's type.
		Value json.RawMessage `json:"value"`
	} `json:"fields"`
}

// restGet reads every page of a REST array endpoint.
func (h *GHProjects) restGet(ctx context.Context, path string) ([]json.RawMessage, error) {
	out, err := h.runGH(ctx, []string{"api", path, "--paginate", "--slurp"}, nil)
	if err != nil {
		return nil, err
	}
	var pages [][]json.RawMessage
	if err := json.Unmarshal(out, &pages); err != nil {
		return nil, &AdapterError{Category: "gh_projects_response", Cause: fmt.Errorf("decode %s: %w", path, err)}
	}
	var all []json.RawMessage
	for _, page := range pages {
		all = append(all, page...)
	}
	return all, nil
}

// restFields returns the project's REST path and the ids of its title, status
// and priority fields.
func (h *GHProjects) restFields(ctx context.Context) (string, []string, error) {
	var (
		base string
		raw  []json.RawMessage
		err  error
	)
	for _, kind := range []string{"users", "orgs"} {
		base = fmt.Sprintf("%s/%s/projectsV2/%d", kind, h.owner, h.projectNumber)
		raw, err = h.restGet(ctx, base+"/fields?per_page=100")
		if err == nil || errors.Is(err, errGHRateLimited) || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return "", nil, err
	}
	var ids []string
	hasStatus := false
	for _, r := range raw {
		var f ghProjectsRESTField
		if err := json.Unmarshal(r, &f); err != nil {
			return "", nil, &AdapterError{Category: "gh_projects_response", Cause: fmt.Errorf("decode project field: %w", err)}
		}
		status := strings.EqualFold(f.Name, h.statusField)
		hasStatus = hasStatus || status
		if status || strings.EqualFold(f.Name, h.priorityField) || strings.EqualFold(f.Name, "Title") {
			ids = append(ids, strconv.FormatInt(f.ID, 10))
		}
	}
	// Without it every open item would silently read as open.
	if !hasStatus {
		return "", nil, fmt.Errorf("%w: gh-projects field %q not found", ErrInvalidConfig, h.statusField)
	}
	return base, ids, nil
}

func (h *GHProjects) restListItems(ctx context.Context) ([]ghProjectsItem, error) {
	base, ids, err := h.restFields(ctx)
	if err != nil {
		return nil, err
	}
	params := url.Values{"per_page": {"100"}, "q": {h.query}, "fields": {strings.Join(ids, ",")}}
	raw, err := h.restGet(ctx, base+"/items?"+params.Encode())
	if err != nil {
		return nil, err
	}
	out := make([]ghProjectsItem, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, r := range raw {
		var in ghProjectsRESTItem
		if err := json.Unmarshal(r, &in); err != nil {
			return nil, &AdapterError{Category: "gh_projects_response", Cause: fmt.Errorf("decode project item: %w", err)}
		}
		if in.NodeID == "" || seen[in.NodeID] {
			continue
		}
		seen[in.NodeID] = true
		item, err := in.item(h)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

// item converts to the GraphQL shape, so both paths share one task mapping.
func (in ghProjectsRESTItem) item(h *GHProjects) (ghProjectsItem, error) {
	// Rebuild through JSON: the GraphQL shape uses anonymous nested types.
	var values, assignees, labels []map[string]any
	for _, f := range in.Fields {
		if !strings.EqualFold(f.Name, h.statusField) && !strings.EqualFold(f.Name, h.priorityField) {
			continue
		}
		var v *struct {
			Name struct {
				Raw string `json:"raw"`
			} `json:"name"`
		}
		if len(f.Value) > 0 {
			if err := json.Unmarshal(f.Value, &v); err != nil {
				return ghProjectsItem{}, &AdapterError{Category: "gh_projects_response", Cause: fmt.Errorf("decode field %q: %w", f.Name, err)}
			}
		}
		if v != nil {
			values = append(values, map[string]any{"name": v.Name.Raw, "field": map[string]any{"name": f.Name}})
		}
	}
	shape := map[string]any{
		"id": in.NodeID, "type": in.ContentType,
		"createdAt": in.CreatedAt, "updatedAt": in.UpdatedAt,
		"fieldValues": map[string]any{"nodes": values},
	}
	if c := in.Content; c != nil {
		for _, a := range c.Assignees {
			assignees = append(assignees, map[string]any{"login": a.Login})
		}
		for _, l := range c.Labels {
			labels = append(labels, map[string]any{"name": l.Name})
		}
		content := map[string]any{
			"__typename": in.ContentType, "id": c.NodeID, "number": c.Number,
			"title": c.Title, "body": c.Body, "state": c.State,
			"createdAt": c.CreatedAt, "updatedAt": c.UpdatedAt, "closedAt": c.ClosedAt,
			"assignees": map[string]any{"nodes": assignees},
			"labels":    map[string]any{"nodes": labels},
		}
		if c.Repository != nil {
			content["repository"] = map[string]any{"nameWithOwner": c.Repository.FullName}
		}
		shape["content"] = content
	}
	data, err := json.Marshal(shape)
	if err != nil {
		return ghProjectsItem{}, err
	}
	var item ghProjectsItem
	err = json.Unmarshal(data, &item)
	return item, err
}
