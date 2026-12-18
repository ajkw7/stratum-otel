package web

import (
	"embed"
	"io/fs"
)

//go:embed static/*
var embeddedFiles embed.FS

// StaticFS returns the filesystem rooted at web/static.
func StaticFS() (fs.FS, error) {
	return fs.Sub(embeddedFiles, "static")
}
