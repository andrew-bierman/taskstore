//go:build !unix

package main

func acquireLock(path string) (func(), error) {
	return func() {}, nil
}
