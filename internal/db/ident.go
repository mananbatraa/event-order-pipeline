package db

import (
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
)

var schemaRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// Table returns the quoted, schema-qualified name of table in schema. It
// panics on an invalid schema name: schema names are compile-time constants.
func Table(schema, table string) string {
	if !schemaRe.MatchString(schema) {
		panic(fmt.Sprintf("db: invalid schema name %q", schema))
	}
	return pgx.Identifier{schema, table}.Sanitize()
}

// ValidSchema reports whether s is a safe schema name.
func ValidSchema(s string) bool { return schemaRe.MatchString(s) }
