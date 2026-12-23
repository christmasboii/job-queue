//go:build !linux

package main

import "errors"

// setCut runs inside the containers only, which are Linux.
func setCut(string, bool) error { return errors.New("needs Linux") }
