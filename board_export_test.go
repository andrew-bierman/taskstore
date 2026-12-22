package taskstore

import "time"

// Default-namespace wrappers for the boardNamespaces methods, kept so the board
// tests can exercise the documented "label." / "meta." defaults directly. The
// adapter itself always calls the boardNamespaces methods with its configured
// prefixes, so these live in the test package rather than in board.go.

func boardMessageToTask(msg BoardMessage) Task {
	return defaultBoardNamespaces().messageToTask(msg)
}

func boardMessageToTaskAt(msg BoardMessage, now time.Time) Task {
	return defaultBoardNamespaces().messageToTaskAt(msg, now)
}

func encodeCreateBoardLabels(input CreateInput) (map[string]string, error) {
	return defaultBoardNamespaces().encodeCreateLabels(input)
}

func encodeBoardLabel(raw string) (string, string, error) {
	return defaultBoardNamespaces().encodeLabel(raw)
}

func encodeBoardMetadataKey(key string) (string, error) {
	return defaultBoardNamespaces().encodeMetadataKey(key)
}

func isReservedBoardAdapterKey(key string) bool {
	return defaultBoardNamespaces().isReserved(key)
}
