package track17

import (
	"context"
	"strings"

	sdk "github.com/SolaTyolo/17track-sdk"
)

// Client is the 17TRACK surface used by tracking (register / stop / retrack / change / delete / info).
// *sdk.Client satisfies this interface.
type Client interface {
	Token() string
	Register(ctx context.Context, items []sdk.RegisterItem) (*sdk.AcceptedRejected[sdk.RegisterAccepted], error)
	StopTrack(ctx context.Context, items []sdk.TrackNumber) (*sdk.AcceptedRejected[sdk.SimpleAccepted], error)
	Retrack(ctx context.Context, items []sdk.TrackNumber) (*sdk.AcceptedRejected[sdk.SimpleAccepted], error)
	ChangeCarrier(ctx context.Context, items []sdk.ChangeCarrierItem) (*sdk.AcceptedRejected[sdk.SimpleAccepted], error)
	DeleteTrack(ctx context.Context, items []sdk.TrackNumber) (*sdk.AcceptedRejected[sdk.SimpleAccepted], error)
	GetTrackInfo(ctx context.Context, items []sdk.TrackNumber) (*sdk.AcceptedRejected[sdk.TrackDetail], error)
}

// NewClientFromToken builds an SDK client. Empty token is allowed (calls fail at request time).
func NewClientFromToken(token string) Client {
	return sdk.New(strings.TrimSpace(token), ClientOptionsFromEnv()...)
}

// NewClientFromEnv builds the platform 17TRACK client from TRACK17_SECRET.
func NewClientFromEnv() Client {
	return WithRateLimit(NewClientFromToken(TokenFromEnv()), DefaultQPS)
}

// Compile-time check: upstream SDK client implements Client.
var _ Client = (*sdk.Client)(nil)
