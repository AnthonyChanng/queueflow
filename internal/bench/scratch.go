package bench

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/anthonychanng/queueflow/internal/store"
	"github.com/anthonychanng/queueflow/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Application names tell the benchmark's own connections apart in
// pg_stat_activity: the ones doing queue work, and the one that watches them.
const (
	appWork    = "queueflow-bench"
	appControl = "queueflow-bench-control"
)

// scratch is a schema created for one run and dropped after it, so runs never
// see each other's jobs and nothing is left behind in the database.
type scratch struct {
	admin  *pgxpool.Pool
	schema string
	base   url.URL
}

// newScratch creates the schema and applies every migration to it.
func newScratch(ctx context.Context, databaseURL string) (*scratch, error) {
	u, err := url.Parse(databaseURL)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		// Never echo the value: it holds a password.
		return nil, errors.New("the benchmark database URL must start with postgres:// or postgresql://")
	}
	admin, err := store.Open(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		admin.Close()
		return nil, err
	}
	// Lower-case hex needs no quoting, in SQL or in search_path.
	s := &scratch{admin: admin, schema: fmt.Sprintf("qf_bench_%x", random), base: *u}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+s.schema); err != nil {
		admin.Close()
		return nil, fmt.Errorf("create the benchmark schema: %w", err)
	}
	setup, err := store.Open(ctx, s.url(appControl, ""))
	if err == nil {
		_, err = migrations.Up(ctx, setup)
		setup.Close()
	}
	if err != nil {
		_ = s.drop()
		return nil, fmt.Errorf("prepare the benchmark schema: %w", err)
	}
	return s, nil
}

// url returns a connection string whose sessions use the scratch schema and
// carry app as their application name. options, when not empty, is passed to
// the server as startup options, such as "-csynchronous_commit=off".
func (s *scratch) url(app, options string) string {
	u := s.base
	q := u.Query()
	q.Set("search_path", s.schema)
	q.Set("application_name", app)
	if options != "" {
		q.Set("options", options)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// drop removes the schema and closes the admin pool. It uses its own deadline,
// so it still runs after the run's context has ended.
func (s *scratch) drop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := s.admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+s.schema+" CASCADE")
	s.admin.Close()
	if err != nil {
		return fmt.Errorf("drop the benchmark schema %s: %w", s.schema, err)
	}
	return nil
}

// Environment records what a result was measured on, so someone else can tell
// whether their setup matches.
type Environment struct {
	Revision string            `json:"git_revision"`
	Modified bool              `json:"git_modified"`
	Go       string            `json:"go_version"`
	OS       string            `json:"os"`
	Arch     string            `json:"arch"`
	CPUs     int               `json:"client_cpus"`
	Postgres string            `json:"postgres_version"`
	Settings map[string]string `json:"postgres_settings"`
	// The limits of PostgreSQL's container, read from its cgroup. Zero means no
	// limit, or one the benchmark could not read.
	PostgresCPUs        float64 `json:"postgres_cpu_limit,omitempty"`
	PostgresMemoryBytes int64   `json:"postgres_memory_limit_bytes,omitempty"`
}

// The settings that decide how much a commit costs and how many sessions fit.
var recordedSettings = []string{
	"fsync", "synchronous_commit", "wal_sync_method", "full_page_writes", "max_wal_size",
	"shared_buffers", "max_connections", "wal_level",
}

func readEnvironment(ctx context.Context, pool *pgxpool.Pool) (Environment, error) {
	env := Environment{
		Revision: "unknown", Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH,
		CPUs: runtime.NumCPU(), Settings: map[string]string{},
	}
	// "go build" stamps the commit into the binary; "go run" does not.
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				env.Revision = s.Value
			case "vcs.modified":
				env.Modified = s.Value == "true"
			}
		}
	}
	if err := pool.QueryRow(ctx, "SELECT current_setting('server_version')").Scan(&env.Postgres); err != nil {
		return env, fmt.Errorf("read the PostgreSQL version: %w", err)
	}
	rows, err := pool.Query(ctx, "SELECT name, current_setting(name) FROM pg_settings WHERE name = ANY($1)", recordedSettings)
	if err != nil {
		return env, fmt.Errorf("read PostgreSQL settings: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return env, err
		}
		env.Settings[name] = value
	}
	if err := rows.Err(); err != nil {
		return env, err
	}
	env.PostgresCPUs, env.PostgresMemoryBytes = readLimits(ctx, pool)
	return env, nil
}
