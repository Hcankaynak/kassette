package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"kassette/internal/engine"
	"kassette/internal/jobs"
	"kassette/internal/store"
)

// maxImportBytes caps one uploaded file.
const maxImportBytes = 32 << 30

// trackingWriter remembers whether the response has started.
type trackingWriter struct {
	http.ResponseWriter
	wrote bool
}

func (t *trackingWriter) Write(p []byte) (int, error) {
	t.wrote = true
	return t.ResponseWriter.Write(p)
}

// fileName turns a tape name into a safe download name.
func fileName(name string) string {
	var b strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	s := strings.Trim(b.String(), "._")
	if s == "" {
		s = "tape"
	}
	return s + ".parquet"
}

func (s *Server) transfer() *engine.Transfer {
	return &engine.Transfer{Store: s.opts.Store, Log: s.opts.Log, Version: s.opts.Version}
}

// exportParquet streams a tape or mixtape as Parquet. The export is
// recorded as a job (it shows in the job history); closing the download
// cancels it.
func (s *Server) exportParquet(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := pathID(r)
		if err != nil {
			s.fail(w, err)
			return
		}
		ref := engine.SourceRef{TapeID: id}
		if kind == "mixtape" {
			ref = engine.SourceRef{MixtapeID: id}
		}
		src, err := engine.LoadSource(r.Context(), s.opts.Store, ref) // 404 / 400 before the download starts
		if err != nil {
			s.fail(w, err)
			return
		}
		h := w.Header()
		h.Set("Content-Type", "application/vnd.apache.parquet")
		h.Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": fileName(src.Name)}))
		h.Set("Cache-Control", "no-store")
		tw := &trackingWriter{ResponseWriter: w}
		tr := s.transfer()
		j, err := s.opts.Runner.Start(jobs.Spec{
			Type: store.JobExport, Params: map[string]any{"source": ref, "format": "parquet"},
			TapeID: ref.TapeID, MixtapeID: ref.MixtapeID, CreatedBy: anonymousUser,
		}, func(ctx context.Context, c *jobs.Control) (any, error) {
			sum, err := tr.Export(ctx, ref, tw, c)
			return sum, err
		})
		if err != nil {
			s.fail(w, err)
			return
		}
		stop := context.AfterFunc(r.Context(), func() { _ = s.opts.Runner.Cancel(j.ID) })
		defer stop()
		_ = s.opts.Runner.Wait(context.Background(), j.ID)
		if !tw.wrote {
			// Failed before the first byte: an error body is still possible.
			fj, _ := s.opts.Store.Jobs().Get(context.Background(), j.ID)
			h.Del("Content-Disposition")
			writeError(w, http.StatusInternalServerError, "export_failed", fmt.Sprintf("export failed: %s", fj.Error), nil)
		}
	}
}

// importTape takes a multipart upload ("file", optional "name",
// "description", "tags") and starts an import job. The file is spooled to
// the data volume first: Parquet is read from the footer, so it needs
// random access.
func (s *Server) importTape(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxImportBytes)
	mr, err := r.MultipartReader()
	if err != nil {
		s.fail(w, &store.ValidationError{Field: "file", Message: "send the file as multipart/form-data"})
		return
	}
	var (
		p        engine.ImportParams
		tmp      *os.File
		size     int64
		keepFile bool
	)
	defer func() {
		if tmp != nil && !keepFile {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()
	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			s.fail(w, &store.ValidationError{Field: "file", Message: "upload interrupted: " + err.Error()})
			return
		}
		switch part.FormName() {
		case "file":
			if tmp != nil {
				s.fail(w, &store.ValidationError{Field: "file", Message: "send one file per import"})
				return
			}
			dir := s.opts.TempDir
			if dir == "" {
				dir = os.TempDir()
			}
			if err := os.MkdirAll(dir, 0o700); err != nil {
				s.fail(w, err)
				return
			}
			if tmp, err = os.CreateTemp(dir, "import-*.parquet"); err != nil {
				s.fail(w, err)
				return
			}
			p.FileName = filepath.Base(part.FileName())
			if size, err = io.Copy(tmp, part); err != nil {
				var mbe *http.MaxBytesError
				if errors.As(err, &mbe) {
					writeError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("files over %d GiB are not accepted", maxImportBytes>>30), nil)
					return
				}
				s.fail(w, &store.ValidationError{Field: "file", Message: "upload interrupted: " + err.Error()})
				return
			}
		case "name", "description", "tags":
			b, _ := io.ReadAll(io.LimitReader(part, 4096))
			v := strings.TrimSpace(string(b))
			switch part.FormName() {
			case "name":
				p.Name = v
			case "description":
				p.Description = v
			case "tags":
				if v != "" {
					for _, t := range strings.Split(v, ",") {
						if t = strings.TrimSpace(t); t != "" {
							p.Tags = append(p.Tags, t)
						}
					}
				}
			}
		}
	}
	if tmp == nil || size == 0 {
		s.fail(w, &store.ValidationError{Field: "file", Message: "choose a Parquet file"})
		return
	}
	f, err := engine.OpenImport(tmp, size)
	if err != nil {
		s.fail(w, err)
		return
	}
	tr := s.transfer()
	file := tmp
	j, err := s.opts.Runner.Start(jobs.Spec{Type: store.JobImport, Params: p, CreatedBy: anonymousUser},
		func(ctx context.Context, c *jobs.Control) (any, error) {
			defer func() {
				file.Close()
				os.Remove(file.Name())
			}()
			sum, err := tr.Import(ctx, f, p, c)
			if sum.TapeID == 0 && err != nil {
				return nil, err
			}
			return sum, err
		})
	if err != nil {
		s.fail(w, err)
		return
	}
	keepFile = true // the job removes it
	writeJSON(w, http.StatusAccepted, j)
}

// CleanTempDir removes upload files left by a previous process.
func CleanTempDir(dir string) {
	matches, _ := filepath.Glob(filepath.Join(dir, "import-*.parquet"))
	for _, m := range matches {
		os.Remove(m)
	}
}
