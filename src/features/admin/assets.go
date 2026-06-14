package admin

import (
	"bytes"
	_ "embed"
	"html/template"
)

//go:embed index.html
var adminHTML string

//go:embed index.css
var adminCSS string

//go:embed index.js
var adminJS string

var adminTemplate = template.Must(template.New("admin").Parse(adminHTML))

type pageData struct {
	Status AdminStatus
	CSS    template.CSS
	JS     template.JS
}

func renderHTML(status AdminStatus) (string, error) {
	var buf bytes.Buffer
	err := adminTemplate.Execute(&buf, pageData{
		Status: status,
		CSS:    template.CSS(adminCSS),
		JS:     template.JS(adminJS),
	})
	if err != nil {
		return "", err
	}
	return buf.String(), nil
}
