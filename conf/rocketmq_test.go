package conf

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ccfos/nightingale/v6/pkg/secu"
	"github.com/stretchr/testify/require"
)

func TestRocketMQConfig(t *testing.T) {
	const key = "0123456789abcdef"
	secret, err := secu.DealWithEncrypt("test-secret", key)
	require.NoError(t, err)
	cfgDir := t.TempDir()
	parse := func(s string) (*ConfigType, error) {
		content := "[Alert.Heartbeat]\nIP = \"127.0.0.1\"\n[Alert.RocketMQ]\n" + s
		require.NoError(t, os.WriteFile(filepath.Join(cfgDir, "config.toml"), []byte(content), 0600))
		return InitConfig(cfgDir, key)
	}
	local, err := parse("")
	require.NoError(t, err)
	require.False(t, local.Alert.RocketMQ.Enable)
	require.True(t, local.Alert.RocketMQ.Produces())
	require.True(t, local.Alert.RocketMQ.Consumes())
	const enabled = "Enable = true\nNameServers = [\"mq.example:9876\"]\n"
	both, err := parse(enabled + fmt.Sprintf("AccessKey = \"id\"\nSecretKey = %q", secret))
	require.NoError(t, err)
	mq := both.Alert.RocketMQ
	require.Equal(t, "test-secret", mq.SecretKey)
	require.Equal(t, "both", mq.Role)
	require.Equal(t, "n9e-alert-events", mq.Topic)
	require.Equal(t, "n9e-alert-dispatch", mq.ConsumerGroup)
	require.Positive(t, mq.ProducerConcurrency)
	require.Positive(t, mq.OutboxMaxBytes)
	require.NotEmpty(t, mq.RetryDelayLevels)
	producer, err := parse(enabled + "Role = \"producer\"")
	require.NoError(t, err)
	require.True(t, producer.Alert.RocketMQ.Produces())
	require.False(t, producer.Alert.RocketMQ.Consumes())
	consumer, err := parse(enabled + "Role = \"consumer\"\nRetryDelayLevels = []")
	require.NoError(t, err)
	require.False(t, consumer.Alert.RocketMQ.Produces())
	require.True(t, consumer.Alert.RocketMQ.Consumes())
	require.Empty(t, consumer.Alert.RocketMQ.RetryDelayLevels)
	for _, line := range []string{"Enable = true", "Enable = true\nNameServers = [\"host\"]", enabled + "Role = \"typo\"", enabled + "AccessKey = \"id\"", enabled + "Topic = \"%RETRY%group\"", enabled + "OutboxMaxBytes = -1", enabled + "ProducerConcurrency = -10", enabled + "SendTimeoutMs = 99999999", enabled + "RetryDelayLevels = [0]", enabled + "RetryDelayLevels = [19]"} {
		_, err := parse(line)
		require.Error(t, err, line)
	}
}
