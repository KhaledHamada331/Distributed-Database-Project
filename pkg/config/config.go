package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// MasterConfig holds configuration for the master node.
type MasterConfig struct {
	ListenAddr   string
	MetaDSN      string
	SlaveNodes   map[string]string
	APIToken     string
	HealthPeriod int
	TLSCertFile  string
	TLSKeyFile   string
}

// SlaveConfig holds configuration for a slave node.
type SlaveConfig struct {
	NodeID         string
	ListenAddr     string
	MySQLDSN       string
	MasterAPIToken string
	TLSCertFile    string
	TLSKeyFile     string
}

// GatewayConfig holds configuration for the API gateway.
type GatewayConfig struct {
	ListenAddr     string
	MasterURL      string
	MasterAPIToken string
	ClientAPIKey   string
	TLSCertFile    string
	TLSKeyFile     string
}

func getEnv(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return defaultVal
	}
	return i
}

// LoadMasterConfig loads master node configuration from environment variables.
func LoadMasterConfig() MasterConfig {
	metaUser := getEnv("META_DB_USER", "root")
	metaPass := getEnv("META_DB_PASS", "")
	metaHost := getEnv("META_DB_HOST", "127.0.0.1")
	metaPort := getEnv("META_DB_PORT", "3306")
	metaName := getEnv("META_DB_NAME", "distributed_meta")

	var dsn string
	if metaPass != "" {
		dsn = fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true", metaUser, metaPass, metaHost, metaPort, metaName)
	} else {
		dsn = fmt.Sprintf("%s@tcp(%s:%s)/%s?parseTime=true", metaUser, metaHost, metaPort, metaName)
	}

	// Parse slave nodes: SLAVE_NODES=slave1=http://127.0.0.1:8001,slave2=http://127.0.0.1:8002,...
	slaveNodes := make(map[string]string)
	if raw := os.Getenv("SLAVE_NODES"); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
			if len(kv) == 2 {
				slaveNodes[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
			}
		}
	}
	if len(slaveNodes) == 0 {
		slaveNodes = map[string]string{
			"slave1": "http://127.0.0.1:8001",
			"slave2": "http://127.0.0.1:8002",
			"slave3": "http://127.0.0.1:8003",
		}
	}

	return MasterConfig{
		ListenAddr:   getEnv("MASTER_ADDR", ":8000"),
		MetaDSN:      dsn,
		SlaveNodes:   slaveNodes,
		APIToken:     getEnv("MASTER_API_TOKEN", "master-secret-token"),
		HealthPeriod: getEnvInt("HEALTH_PERIOD_SECONDS", 5),
		TLSCertFile:  getEnv("TLS_CERT_FILE", ""),
		TLSKeyFile:   getEnv("TLS_KEY_FILE", ""),
	}
}

// LoadSlaveConfig loads slave node configuration from environment variables.
func LoadSlaveConfig() SlaveConfig {
	slaveUser := getEnv("SLAVE_DB_USER", "root")
	slavePass := getEnv("SLAVE_DB_PASS", "")
	slaveHost := getEnv("SLAVE_DB_HOST", "127.0.0.1")
	slavePort := getEnv("SLAVE_DB_PORT", "3306")
	slaveName := getEnv("SLAVE_DB_NAME", "slave_db")

	var dsn string
	if slavePass != "" {
		dsn = fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true", slaveUser, slavePass, slaveHost, slavePort, slaveName)
	} else {
		dsn = fmt.Sprintf("%s@tcp(%s:%s)/%s?parseTime=true", slaveUser, slaveHost, slavePort, slaveName)
	}

	return SlaveConfig{
		NodeID:         getEnv("NODE_ID", "slave1"),
		ListenAddr:     getEnv("SLAVE_ADDR", ":8001"),
		MySQLDSN:       dsn,
		MasterAPIToken: getEnv("MASTER_API_TOKEN", "master-secret-token"),
		TLSCertFile:    getEnv("TLS_CERT_FILE", ""),
		TLSKeyFile:     getEnv("TLS_KEY_FILE", ""),
	}
}

// LoadGatewayConfig loads gateway configuration from environment variables.
func LoadGatewayConfig() GatewayConfig {
	return GatewayConfig{
		ListenAddr:     getEnv("GATEWAY_ADDR", ":9000"),
		MasterURL:      getEnv("MASTER_URL", "http://127.0.0.1:8000"),
		MasterAPIToken: getEnv("MASTER_API_TOKEN", "master-secret-token"),
		ClientAPIKey:   getEnv("CLIENT_API_KEY", "client-api-key"),
		TLSCertFile:    getEnv("TLS_CERT_FILE", ""),
		TLSKeyFile:     getEnv("TLS_KEY_FILE", ""),
	}
}
