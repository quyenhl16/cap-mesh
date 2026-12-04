//go:build !linux

package main

import "fmt"

func replaceProcess(path string, args []string) error {
	return fmt.Errorf("the container launcher requires Linux")
}
