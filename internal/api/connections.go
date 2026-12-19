package api

import (
	"context"
	"net/http"
	"time"

	"kassette/internal/kafkax"
	"kassette/internal/store"
)

// connectionDTO is the browser-facing shape. Secrets are write-only: they are
// accepted on input and only reported back as has_* booleans.
type connectionDTO struct {
	ID                int64    `json:"id"`
	Name              string   `json:"name"`
	Environment       string   `json:"environment"`
	BootstrapServers  []string `json:"bootstrap_servers"`
	Security          string   `json:"security"`
	TLS               bool     `json:"tls"`
	TLSSkipVerify     bool     `json:"tls_skip_verify"`
	CACert            string   `json:"ca_cert"`
	SASLUsername      string   `json:"sasl_username"`
	SchemaRegistryURL string   `json:"schema_registry_url"`
	HasSASLPassword   bool     `json:"has_sasl_password"`
	HasSRCredentials  bool     `json:"has_schema_registry_credentials"`
	CreatedAt         string   `json:"created_at"`
	UpdatedAt         string   `json:"updated_at"`
}

func toDTO(c store.Connection) connectionDTO {
	return connectionDTO{
		ID: c.ID, Name: c.Name, Environment: string(c.Environment), BootstrapServers: c.BootstrapServers,
		Security: string(c.Security), TLS: c.TLS, TLSSkipVerify: c.TLSSkipVerify, CACert: c.CACert,
		SASLUsername: c.SASLUsername, SchemaRegistryURL: c.SchemaRegistryURL,
		HasSASLPassword:  c.Secrets.SASLPassword != "",
		HasSRCredentials: c.Secrets.SchemaRegistryUsername != "" || c.Secrets.SchemaRegistryPassword != "",
		CreatedAt:        c.CreatedAt.Format(time.RFC3339), UpdatedAt: c.UpdatedAt.Format(time.RFC3339),
	}
}

// connectionInput is the create/update/test body. Secret fields are pointers:
// omitted (null) keeps the stored value on update, "" clears it.
type connectionInput struct {
	ID                     int64    `json:"id,omitempty"` // only for POST /connections/test: reuse stored secrets
	Name                   string   `json:"name"`
	Environment            string   `json:"environment"`
	BootstrapServers       []string `json:"bootstrap_servers"`
	Security               string   `json:"security"`
	TLS                    bool     `json:"tls"`
	TLSSkipVerify          bool     `json:"tls_skip_verify"`
	CACert                 string   `json:"ca_cert"`
	SASLUsername           string   `json:"sasl_username"`
	SASLPassword           *string  `json:"sasl_password"`
	SchemaRegistryURL      string   `json:"schema_registry_url"`
	SchemaRegistryUsername *string  `json:"schema_registry_username"`
	SchemaRegistryPassword *string  `json:"schema_registry_password"`
}

func (in connectionInput) apply(base store.Connection) store.Connection {
	c := base
	c.Name, c.Environment, c.BootstrapServers = in.Name, store.Environment(in.Environment), in.BootstrapServers
	c.Security, c.TLS, c.TLSSkipVerify = store.SecurityProtocol(in.Security), in.TLS, in.TLSSkipVerify
	c.CACert, c.SASLUsername, c.SchemaRegistryURL = in.CACert, in.SASLUsername, in.SchemaRegistryURL
	if in.SASLPassword != nil {
		c.Secrets.SASLPassword = *in.SASLPassword
	}
	if in.SchemaRegistryUsername != nil {
		c.Secrets.SchemaRegistryUsername = *in.SchemaRegistryUsername
	}
	if in.SchemaRegistryPassword != nil {
		c.Secrets.SchemaRegistryPassword = *in.SchemaRegistryPassword
	}
	return c
}

func (s *Server) listConnections(w http.ResponseWriter, r *http.Request) {
	cs, err := s.opts.Store.Connections().List(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]connectionDTO, 0, len(cs))
	for _, c := range cs {
		out = append(out, toDTO(c))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

func (s *Server) getConnection(w http.ResponseWriter, r *http.Request) {
	c, ok := s.loadConnection(w, r)
	if ok {
		writeJSON(w, http.StatusOK, toDTO(c))
	}
}

func (s *Server) createConnection(w http.ResponseWriter, r *http.Request) {
	var in connectionInput
	if err := decodeJSON(r, &in); err != nil {
		s.fail(w, err)
		return
	}
	c, err := s.opts.Store.Connections().Create(r.Context(), in.apply(store.Connection{}))
	if err != nil {
		s.fail(w, err)
		return
	}
	s.opts.Log.Info("connection created", "id", c.ID, "name", c.Name, "env", c.Environment)
	writeJSON(w, http.StatusCreated, toDTO(c))
}

func (s *Server) updateConnection(w http.ResponseWriter, r *http.Request) {
	existing, ok := s.loadConnection(w, r)
	if !ok {
		return
	}
	var in connectionInput
	if err := decodeJSON(r, &in); err != nil {
		s.fail(w, err)
		return
	}
	c, err := s.opts.Store.Connections().Update(r.Context(), in.apply(existing))
	if err != nil {
		s.fail(w, err)
		return
	}
	s.opts.Log.Info("connection updated", "id", c.ID, "name", c.Name, "env", c.Environment)
	writeJSON(w, http.StatusOK, toDTO(c))
}

func (s *Server) deleteConnection(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	if err := s.opts.Store.Connections().Delete(r.Context(), id); err != nil {
		s.fail(w, err)
		return
	}
	s.opts.Log.Info("connection deleted", "id", id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) loadConnection(w http.ResponseWriter, r *http.Request) (store.Connection, bool) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return store.Connection{}, false
	}
	c, err := s.opts.Store.Connections().Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return c, false
	}
	return c, true
}

// ---------------------------------------------------------------- kafka calls

func (s *Server) withAdmin(w http.ResponseWriter, r *http.Request, c store.Connection, fn func(context.Context, KafkaAdmin) (any, error)) {
	adm, err := s.opts.AdminFactory(c)
	if err != nil {
		writeError(w, http.StatusBadRequest, "kafka_config", err.Error(), nil)
		return
	}
	defer adm.Close()
	ctx, cancel := context.WithTimeout(r.Context(), s.opts.KafkaTimeout)
	defer cancel()
	res, err := fn(ctx, adm)
	if err != nil {
		writeError(w, http.StatusBadGateway, "kafka", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) testConnection(w http.ResponseWriter, r *http.Request) {
	c, ok := s.loadConnection(w, r)
	if !ok {
		return
	}
	s.withAdmin(w, r, c, func(ctx context.Context, a KafkaAdmin) (any, error) { return a.Test(ctx) })
}

// testUnsavedConnection tests the form contents before saving. If id is set,
// secrets that the form leaves untouched come from the stored connection.
func (s *Server) testUnsavedConnection(w http.ResponseWriter, r *http.Request) {
	var in connectionInput
	if err := decodeJSON(r, &in); err != nil {
		s.fail(w, err)
		return
	}
	base := store.Connection{}
	if in.ID > 0 {
		var err error
		if base, err = s.opts.Store.Connections().Get(r.Context(), in.ID); err != nil {
			s.fail(w, err)
			return
		}
	}
	c := in.apply(base)
	if c.Name == "" {
		c.Name = "unsaved"
	}
	if c.Environment == "" {
		c.Environment = store.EnvLocal
	}
	c.Normalize()
	if err := c.Validate(); err != nil {
		s.fail(w, err)
		return
	}
	s.withAdmin(w, r, c, func(ctx context.Context, a KafkaAdmin) (any, error) { return a.Test(ctx) })
}

func (s *Server) connectionTopics(w http.ResponseWriter, r *http.Request) {
	c, ok := s.loadConnection(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter, isRegex := q.Get("q"), false
	if re := q.Get("regex"); re != "" {
		filter, isRegex = re, true
		if _, err := kafkax.TopicMatcher(re, true); err != nil {
			s.fail(w, &store.ValidationError{Field: "regex", Message: err.Error()})
			return
		}
	}
	s.withAdmin(w, r, c, func(ctx context.Context, a KafkaAdmin) (any, error) {
		ts, err := a.Topics(ctx, filter, isRegex)
		if err != nil {
			return nil, err
		}
		return map[string]any{"items": ts}, nil
	})
}

func (s *Server) connectionGroups(w http.ResponseWriter, r *http.Request) {
	c, ok := s.loadConnection(w, r)
	if !ok {
		return
	}
	s.withAdmin(w, r, c, func(ctx context.Context, a KafkaAdmin) (any, error) {
		gs, err := a.Groups(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"items": gs}, nil
	})
}
