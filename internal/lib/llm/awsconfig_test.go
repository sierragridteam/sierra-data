package llm

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// awsHome points the SDK at a config file of its own and puts a stand-in for
// the AWS CLI first in PATH.
func awsHome(t *testing.T, config, cli string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config")
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "aws"), []byte("#!/bin/sh\n"+cli), 0o700))
	for name, value := range map[string]string{
		"AWS_CONFIG_FILE": path, "AWS_SHARED_CREDENTIALS_FILE": filepath.Join(dir, "none"),
		"AWS_PROFILE": "grid", "AWS_DEFAULT_PROFILE": "", "AWS_REGION": "", "AWS_DEFAULT_REGION": "",
		"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_SESSION_TOKEN": "",
		"PATH": dir + string(os.PathListSeparator) + os.Getenv("PATH"),
	} {
		t.Setenv(name, value)
	}
}

const loginRole = `[profile management]
login_session = arn:aws:sts::111111111111:assumed-role/Someone/x
region = us-east-2
[profile grid]
source_profile = management
role_arn = arn:aws:iam::222222222222:role/apply
region = us-west-2
`

func TestLoadAWSConfigRoleFromAnAWSLoginProfile(t *testing.T) {
	awsHome(t, loginRole, `[ "$*" = "configure export-credentials --profile grid --format process" ] && [ "$AWS_REGION" = "$WANT_REGION" ] || exit 1
echo '{"Version":1,"AccessKeyId":"id","SecretAccessKey":"secret","SessionToken":"token","Expiration":"2099-01-01T00:00:00Z"}'`)
	t.Setenv("WANT_REGION", "us-west-2")
	// Keys left in the environment do not stand in for the profile.
	t.Setenv("AWS_ACCESS_KEY_ID", "leftover")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "leftover")
	cfg, err := loadAWSConfig(context.Background(), "us-west-2")
	require.NoError(t, err)
	assert.Equal(t, "us-west-2", cfg.Region)
	creds, err := cfg.Credentials.Retrieve(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "id", creds.AccessKeyID)
	assert.Equal(t, "token", creds.SessionToken)
	assert.True(t, creds.CanExpire)

	// Without a Region from the caller, the source profile's is not taken for it.
	cfg, err = loadAWSConfig(context.Background(), "")
	require.NoError(t, err)
	assert.Empty(t, cfg.Region)
}

func TestLoadAWSConfigStillReportsAMissingSourceProfile(t *testing.T) {
	awsHome(t, "[profile grid]\nsource_profile = nowhere\nrole_arn = arn:aws:iam::222222222222:role/apply\n", "exit 1")
	_, err := loadAWSConfig(context.Background(), "us-west-2")
	require.ErrorContains(t, err, "nowhere")
}

func TestLoadAWSConfigStillReportsASourceWithoutCredentials(t *testing.T) {
	awsHome(t, "[profile empty]\nregion = us-east-2\n[profile grid]\nsource_profile = empty\nrole_arn = arn:aws:iam::222222222222:role/apply\n", "exit 1")
	_, err := loadAWSConfig(context.Background(), "us-west-2")
	require.ErrorContains(t, err, "empty")
}
