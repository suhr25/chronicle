// Package ui serves the embedded Chronicle observability dashboard.
//
// Static HTML, CSS, and JavaScript assets are compiled into the binary with
// embed.FS so the process can host a complete browser UI with no Node build
// step and no external network fetches. Handler serves those assets, returns
// index.html for the root path and /ui/ single-page routes, and refuses to
// shadow API, metrics, health, or debug paths.
package ui
