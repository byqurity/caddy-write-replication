package admin

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
)

type Provider interface {
	LoadAdminStatus() (AdminStatus, error)
	LoadJobDetail(jobID string) (JobDetailResponse, error)
}

func Serve(w http.ResponseWriter, req *http.Request, provider Provider) error {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return nil
	}

	if wantsJSON(req) {
		return serveJSON(w, req, provider)
	}

	status, err := provider.LoadAdminStatus()
	if err != nil {
		http.Error(w, "admin status unavailable", http.StatusInternalServerError)
		return nil
	}

	return writeHTML(w, req, status)
}

func serveJSON(w http.ResponseWriter, req *http.Request, provider Provider) error {
	query := req.URL.Query()
	jobID := strings.TrimSpace(query.Get("job"))
	wantDetails := query.Get("details") == "1"

	if jobID != "" && wantDetails {
		detail, err := provider.LoadJobDetail(jobID)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				http.Error(w, "job not found", http.StatusNotFound)
				return nil
			}
			http.Error(w, "job details unavailable", http.StatusInternalServerError)
			return nil
		}
		return writeJSON(w, req, detail)
	}

	status, err := provider.LoadAdminStatus()
	if err != nil {
		http.Error(w, "admin status unavailable", http.StatusInternalServerError)
		return nil
	}

	return writeJSON(w, req, status)
}

func wantsJSON(req *http.Request) bool {
	if req.URL.Query().Get("details") == "1" || req.URL.Query().Get("job") != "" {
		return true
	}
	return strings.Contains(strings.ToLower(req.Header.Get("Accept")), "application/json")
}

func writeJSON(w http.ResponseWriter, req *http.Request, payload any) error {
	body, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if req.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
	return nil
}

func writeHTML(w http.ResponseWriter, req *http.Request, status AdminStatus) error {
	body, err := renderHTML(status)
	if err != nil {
		return err
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if req.Method != http.MethodHead {
		_, _ = w.Write([]byte(body))
	}
	return nil
}
