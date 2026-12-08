package eventledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
)

// planItem is one durable step of a capture plan.
type planItem struct {
	Pos  int64
	Kind string // kindPublication, kindAdvance, kindGap or kindDiscontinuity
	// Commit is the publication, or the already complete destination of an
	// advance or discontinuity. A discontinuity toward a destination that is
	// still to be published has none: the checkpoint only names fully
	// accounted commits.
	Commit string
	Parent string // publication first parent; empty for a root commit
	Note   string
}

// planner turns an observation window into an exact ordered plan.
type planner struct {
	ctx     context.Context
	q       querier
	through string
	anyPub  bool              // the ledger already holds publications
	planned map[string]string // planned publication -> first parent
	lastGap bool              // the last ledger entry or planned item is a gap
	items   []planItem
}

func (p *planner) add(kind, commit, parent, note string) {
	p.items = append(p.items, planItem{Pos: int64(len(p.items) + 1), Kind: kind, Commit: commit, Parent: parent, Note: boundedNote(note)})
	if kind != kindAdvance {
		p.lastGap = kind == kindGap
	}
}

// gap records unprovable coverage. Consecutive gaps are one gap: an entry
// stands for unprovable coverage between its neighbors.
func (p *planner) gap(note string) {
	if !p.lastGap {
		p.add(kindGap, "", "", note)
	}
}

// publishedParent returns a published (or planned) commit's first parent.
func (p *planner) publishedParent(c string) (parent string, known bool, err error) {
	if parent, ok := p.planned[c]; ok {
		return parent, true, nil
	}
	if !p.anyPub {
		return "", false, nil
	}
	var ps sql.NullString
	err = p.q.QueryRowContext(p.ctx, "SELECT parent_hash FROM ledger_publications WHERE commit_hash = ?", c).Scan(&ps)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("event ledger: publication lookup: %w", err)
	}
	return ps.String, true, nil
}

func (p *planner) known(c string) (bool, error) {
	_, known, err := p.publishedParent(c)
	return known, err
}

// advances reports whether published commit c reaches target by first
// parents through published commits only: main moving from target to c is
// then an ordinary first-parent advance, not a discontinuity.
func (p *planner) advances(c, target string) (bool, error) {
	for c != "" {
		if c == target {
			return true, nil
		}
		parent, known, err := p.publishedParent(c)
		if err != nil || !known {
			return false, err
		}
		c = parent
	}
	return false, nil
}

// buildPlan records, in observation order, explicit gaps for unprovable
// coverage, a discontinuity notice when main did not advance by first parent,
// and every not yet published commit on the first-parent path to each
// observed state, oldest first.
func buildPlan(ctx context.Context, q querier, through string, anyPub, lastGap bool, w window) ([]planItem, error) {
	p := &planner{ctx: ctx, q: q, through: through, anyPub: anyPub, planned: map[string]string{}, lastGap: lastGap}
	for _, s := range w.Steps {
		if s.Gap != "" {
			p.gap(s.Gap)
			continue
		}
		if err := p.observe(s.Head); err != nil {
			return nil, err
		}
	}
	return p.items, nil
}

func (p *planner) observe(head string) error {
	if err := validHash(head); err != nil {
		return err
	}
	if head == p.through {
		return nil
	}
	// Never read the history of a commit whose object is gone (Dolt drops
	// the session on a ghost commit); a positively missing state is loss.
	if exists, err := commitExists(p.ctx, p.q, head); err != nil {
		return fmt.Errorf("event ledger: probe %s: %w", head, err)
	} else if !exists {
		p.gap(fmt.Sprintf("%s state %s observed in the source reflog is unavailable", SourceBranch, head))
		return nil
	}
	if known, err := p.known(head); err != nil {
		return err
	} else if known {
		advance, err := p.continues(head)
		if err != nil {
			return err
		}
		if advance {
			p.add(kindAdvance, head, "", "")
		} else {
			p.add(kindDiscontinuity, head, "", fmt.Sprintf("%s moved from %s to already published %s", SourceBranch, orNone(p.through), head))
		}
		p.through = head
		return nil
	}
	firstParent, err := p.ancestry(head)
	if err != nil {
		return err
	}
	// The range excludes everything reachable from the through commit,
	// including side-branch commits that a merge published only as part of
	// the merge. Outside it the walk follows first parents one commit at a
	// time, so it stops at a commit this ledger published (or a root), never
	// at a merely reachable one. A missing ancestor ends the walk; the
	// publication above it is then unavailable at apply time.
	var chain []string
	fork := ""
	for c := head; ; {
		chain = append(chain, c)
		parent, ok := firstParent[c]
		if !ok {
			var err error
			if parent, err = p.parentOf(c); err != nil {
				return err
			}
			firstParent[c] = parent
		}
		if parent == "" {
			break
		}
		if k, err := p.known(parent); err != nil {
			return err
		} else if k {
			fork = parent
			break
		}
		if _, ok := firstParent[parent]; !ok {
			exists, err := commitExists(p.ctx, p.q, parent)
			if err != nil {
				return fmt.Errorf("event ledger: probe %s: %w", parent, err)
			}
			if !exists {
				break
			}
		}
		c = parent
	}
	if p.through != "" {
		advance, err := p.continuesFrom(fork)
		if err != nil {
			return err
		}
		if !advance {
			p.add(kindDiscontinuity, "", "", fmt.Sprintf("%s moved from %s to %s, which does not descend from it by first parent (fork point %s)", SourceBranch, p.through, head, orNone(fork)))
		}
	}
	slices.Reverse(chain)
	for _, c := range chain {
		p.add(kindPublication, c, firstParent[c], "")
		p.planned[c] = firstParent[c]
	}
	p.through = head
	return nil
}

// continues reports whether published head descends from the through
// commit by first parent through published commits.
func (p *planner) continues(head string) (bool, error) {
	if p.through == "" {
		return true, nil
	}
	return p.advances(head, p.through)
}

func (p *planner) continuesFrom(fork string) (bool, error) {
	if fork == "" {
		return false, nil
	}
	return p.advances(fork, p.through)
}

func (p *planner) parentOf(c string) (string, error) {
	parents, err := commitParents(p.ctx, p.q, c)
	if err != nil {
		return "", err
	}
	if len(parents) == 0 {
		return "", nil
	}
	return parents[0], nil
}

// ancestry maps commits reachable from head but not from the current through
// commit to their first parent ("" for a root). A through commit whose object
// is gone bounds nothing; the walk then stops at the nearest published
// commit instead.
func (p *planner) ancestry(head string) (map[string]string, error) {
	spec := head
	if p.through != "" {
		exists, err := commitExists(p.ctx, p.q, p.through)
		if err != nil {
			return nil, fmt.Errorf("event ledger: probe %s: %w", p.through, err)
		}
		if exists {
			spec = p.through + ".." + head
		}
	}
	return logParents(p.ctx, p.q, spec)
}

func logParents(ctx context.Context, q querier, spec string) (map[string]string, error) {
	rows, err := q.QueryContext(ctx, "SELECT commit_hash, parents FROM dolt_log('"+spec+"', '--parents')")
	if err != nil {
		return nil, fmt.Errorf("event ledger: read history %s: %w", spec, err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var h, parents string
		if err := rows.Scan(&h, &parents); err != nil {
			return nil, err
		}
		first := ""
		if ps := splitParents(parents); len(ps) > 0 {
			first = ps[0]
		}
		out[h] = first
	}
	return out, rows.Err()
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}
