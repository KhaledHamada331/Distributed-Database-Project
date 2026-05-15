package db

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// EnsureDatabase creates the target database if it does not exist.
func EnsureDatabase(dsn string) error {
	dbName, rootDSN := extractDBName(dsn)
	if dbName == "" {
		return nil
	}
	conn, err := sql.Open("mysql", rootDSN)
	if err != nil {
		return fmt.Errorf("open root connection: %w", err)
	}
	defer conn.Close()
	conn.SetConnMaxLifetime(10 * time.Second)
	_, err = conn.Exec(fmt.Sprintf(
		"CREATE DATABASE IF NOT EXISTS `%s` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
		dbName,
	))
	return err
}

// OpenMySQL opens a MySQL database with sensible connection pool settings.
func OpenMySQL(dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return db, nil
}

// QuoteIdentifier safely back-ticks a MySQL identifier.
func QuoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// extractDBName splits a DSN into the database name and a DSN without it.
func extractDBName(dsn string) (string, string) {
	idx := strings.LastIndex(dsn, "/")
	if idx < 0 {
		return "", dsn
	}
	after := dsn[idx+1:]
	var dbName, params string
	if q := strings.Index(after, "?"); q >= 0 {
		dbName = after[:q]
		params = after[q:]
	} else {
		dbName = after
	}
	if dbName == "" {
		return "", dsn
	}
	return dbName, dsn[:idx+1] + params
}
