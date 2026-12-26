package pgxaws

import (
	"context"
	"errors"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"
	"github.com/jackc/pgx/v5"
)

var _ Authorizer = (*RDSAuth)(nil)

// RDSAuth is an implementation of pgxaws.Authorizer that uses AWS RDS IAM authentication.
type RDSAuth struct {
	// Config is the AWS configuration.
	Config *aws.Config
}

// Authorize authorizes the connection to AWS RDS using IAM authentication.
func (x *RDSAuth) Authorize(ctx context.Context, config *pgx.ConnConfig) (*string, error) {
	if x == nil || x.Config == nil {
		return nil, errors.New("pgxaws: aws config is nil")
	}
	if config == nil {
		return nil, errors.New("pgxaws: conn config is nil")
	}

	port := config.Port
	if port == 0 {
		port = 5432
	}

	endpoint := config.Host + ":" + strconv.Itoa(int(port))
	// build token
	token, err := auth.BuildAuthToken(ctx, endpoint, x.Config.Region, config.User, x.Config.Credentials)
	if err != nil {
		return nil, err
	}

	return &token, nil
}
