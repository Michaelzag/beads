package db

import (
	"context"
	"fmt"
	"strings"

	"github.com/steveyegge/beads/internal/storage/domain"
	"github.com/steveyegge/beads/internal/storage/eventprovenance"
	"github.com/steveyegge/beads/internal/types"
)

func NewEventsSQLRepository(runner Runner) domain.EventsSQLRepository {
	return &eventsSQLRepositoryImpl{runner: runner}
}

type eventsSQLRepositoryImpl struct {
	runner Runner
}

var _ domain.EventsSQLRepository = (*eventsSQLRepositoryImpl)(nil)

func (r *eventsSQLRepositoryImpl) Record(ctx context.Context, evt domain.Event, opts domain.RecordEventOpts) error {
	table := "events"
	if opts.UseWispsTable {
		table = "wisp_events"
	}
	eligible := (evt.Type != types.EventLabelAdded && evt.Type != types.EventLabelRemoved) ||
		!strings.HasPrefix(evt.NewValue, "repo:")
	err := eventprovenance.Record(ctx, r.runner, table, eventprovenance.Event{
		IssueID: evt.IssueID, Type: string(evt.Type), Actor: evt.Actor,
		OldValue: eventprovenance.String(evt.OldValue), NewValue: eventprovenance.String(evt.NewValue),
	}, eligible)
	if err != nil {
		return fmt.Errorf("db: record event in %s: %w", table, err)
	}
	return nil
}
