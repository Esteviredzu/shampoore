//go:build !linux || android

package netdial

func setSocketMark(int, int) error { return nil }
