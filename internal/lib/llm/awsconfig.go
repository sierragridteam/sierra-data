package llm

import (
	"cmp"
	"context"
	"errors"
	"os"
	"os/exec"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/processcreds"
)

// loadAWSConfig is the SDK's own configuration, plus one kind of profile it
// refuses: a role whose source_profile signs in with `aws login`. The SDK (up
// to config v1.34.6) reads login_session on the profile itself but not on its
// source, and fails with a SharedConfigAssumeRoleError. The AWS CLI, which
// made that session, understands both, so it is asked for the credentials, and
// again whenever they run out. A hosted task has no profile and never gets here.
func loadAWSConfig(ctx context.Context, region string) (aws.Config, error) {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	var source awsconfig.SharedConfigAssumeRoleError
	// Err is set when the source profile does not exist: a mistake to report.
	if err == nil || !errors.As(err, &source) || source.Err != nil {
		return cfg, err
	}
	if _, lookErr := exec.LookPath("aws"); lookErr != nil {
		return aws.Config{}, errors.Join(err, lookErr)
	}
	// The CLI finds the profile as the SDK did, in AWS_PROFILE.
	cli := processcreds.NewProviderCommand(processcreds.NewCommandBuilderFunc(func(ctx context.Context) (*exec.Cmd, error) {
		cmd := exec.CommandContext(ctx, "aws", "configure", "export-credentials", "--format", "process")
		cmd.Stderr = os.Stderr // "your session has expired, run aws login"
		return cmd, nil
	}))
	// The source profile loads by itself; it gives the other settings, except the
	// Region, which is not the role's.
	cfg, err = awsconfig.LoadDefaultConfig(ctx, append(opts,
		awsconfig.WithSharedConfigProfile(source.Profile),
		awsconfig.WithCredentialsProvider(aws.NewCredentialsCache(cli)))...)
	if err == nil && region == "" {
		cfg.Region = cmp.Or(os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION"))
	}
	return cfg, err
}
