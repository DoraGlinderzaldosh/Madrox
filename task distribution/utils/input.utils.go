package utils

import (
	"archive/zip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// UnzipCSVs opens a zip archive at zipPath, extracts all .csv files
// into a temporary directory, and returns open *os.File handles for each.
// The caller is responsible for closing the files when done.
func UnzipCSVs(zipPath string) ([]*os.File, error) {
	r, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, fmt.Errorf("opening zip %q: %w", zipPath, err)
	}
	defer r.Close()

	tmpDir, err := os.MkdirTemp("", "iid_csvs_*")
	if err != nil {
		return nil, fmt.Errorf("creating temp dir: %w", err)
	}

	var csvFiles []*os.File

	for _, f := range r.File {
		if f.FileInfo().IsDir() {
			continue
		}
		if !strings.EqualFold(filepath.Ext(f.Name), ".csv") {
			continue
		}

		// Sanitize path to prevent zip-slip
		destPath := filepath.Join(tmpDir, filepath.Base(f.Name))

		if err := extractFile(f, destPath); err != nil {
			// Close any already-opened files before returning
			for _, opened := range csvFiles {
				opened.Close()
			}
			os.RemoveAll(tmpDir)
			return nil, fmt.Errorf("extracting %q: %w", f.Name, err)
		}

		fd, err := os.Open(destPath)
		if err != nil {
			for _, opened := range csvFiles {
				opened.Close()
			}
			os.RemoveAll(tmpDir)
			return nil, fmt.Errorf("opening extracted csv %q: %w", destPath, err)
		}

		csvFiles = append(csvFiles, fd)
	}

	if len(csvFiles) == 0 {
		os.RemoveAll(tmpDir)
		return nil, fmt.Errorf("no csv files found in %q", zipPath)
	}

	return csvFiles, nil
}

func extractFile(f *zip.File, destPath string) error {
	rc, err := f.Open()
	if err != nil {
		return err
	}
	defer rc.Close()

	out, err := os.Create(destPath)
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, rc)
	return err
}
