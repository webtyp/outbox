package outbox

import (
	"sync"

	"webtyp.com/backoff"
	"webtyp.com/model"
	"webtyp.com/orm"
	"webtyp.com/time"
)

type State string

const (
	StatePending   State = "pending"
	StateDelivered State = "delivered"
	StateRejected  State = "rejected"
)

type Verdict uint8

const (
	Delivered Verdict = iota + 1
	Rejected
	Retry
)

type Result struct {
	Verdict Verdict
	Reason  string
}

type Sender interface {
	Send(m *Mutation) Result
}

type Entry struct {
	Op       string
	Payload  []byte
	Coalesce string
}

type Report struct {
	Delivered int
	Rejected  int
	Blocked   bool
}

type Outbox struct {
	db         *orm.DB
	ids        model.IDGenerator
	now        func() time.Nano
	retry      backoff.Policy
	mu         sync.Mutex
	counter    int64
	inDelivery bool
	inFlight   string
}

func New(db *orm.DB, ids model.IDGenerator, now func() time.Nano) (*Outbox, error) {
	if db == nil || ids == nil || now == nil {
		return nil, errRequired
	}

	retry, retryErr := backoff.New(firstRetryDelay, longestRetryDelay)
	if retryErr != nil {
		return nil, retryErr
	}

	m := &Mutation{}
	qb := db.Query(m).OrderBy(Mutation_.Seq).Desc().Limit(1)
	err := qb.ReadOne()
	if err != nil && !orm.IsNotFound(err) {
		return nil, err
	}

	c := m.Seq

	return &Outbox{
		db:      db,
		ids:     ids,
		now:     now,
		retry:   retry,
		counter: c,
	}, nil
}

func (o *Outbox) Enqueue(e Entry) (id string, err error) {
	if e.Op == "" {
		return "", errOpRequired
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	var existing *Mutation
	if e.Coalesce != "" {
		existing = &Mutation{}
		qb := o.db.Query(existing).
			Where(Mutation_.Op).Eq(e.Op).
			Where(Mutation_.Coalesce).Eq(e.Coalesce).
			Where(Mutation_.State).Eq(string(StatePending)).
			Limit(1)

		err = qb.ReadOne()
		if err != nil {
			if orm.IsNotFound(err) {
				existing = nil
			} else {
				return "", err
			}
		}
	}

	if existing != nil && existing.Id != o.inFlight {
		existing.Payload = e.Payload
		existing.Reason = ""
		err = o.db.UpdateFields(existing, []string{Mutation_.Payload, Mutation_.Reason}, orm.Eq(Mutation_.Id, existing.Id))
		if err != nil {
			return "", err
		}
		return existing.Id, nil
	}

	o.counter++
	newMut := &Mutation{
		Id:            o.ids.NewID(),
		Seq:           o.counter,
		Op:            e.Op,
		Payload:       e.Payload,
		Coalesce:      e.Coalesce,
		State:         string(StatePending),
		Attempts:      0,
		NextAttemptAt: 0,
		DeliveredAt:   0,
		CreatedAt:     o.now(),
	}

	err = o.db.Create(newMut)
	if err != nil {
		return "", err
	}

	return newMut.Id, nil
}

func (o *Outbox) Deliver(s Sender) (Report, error) {
	o.mu.Lock()
	if o.inDelivery {
		o.mu.Unlock()
		return Report{}, errDeliveryInProgress
	}
	o.inDelivery = true
	o.mu.Unlock()

	defer func() {
		o.mu.Lock()
		o.inDelivery = false
		o.mu.Unlock()
	}()

	var rep Report
	var handled []string

	for {
		o.mu.Lock()
		m := &Mutation{}
		qb := o.db.Query(m).
			Where(Mutation_.State).Eq(string(StatePending)).
			OrderBy(Mutation_.Seq).Asc().
			Limit(1)

		err := qb.ReadOne()
		if err != nil {
			o.mu.Unlock()
			if orm.IsNotFound(err) {
				return rep, nil
			}
			return rep, err
		}

		if m.NextAttemptAt > o.now() {
			rep.Blocked = true
			o.mu.Unlock()
			return rep, nil
		}

		for _, h := range handled {
			if h == m.Id {
				o.mu.Unlock()
				return rep, boxError(string(errNotPersisted) + m.Id)
			}
		}
		handled = append(handled, m.Id)

		o.inFlight = m.Id
		o.mu.Unlock()

		res := s.Send(m)

		o.mu.Lock()
		o.inFlight = ""
		switch res.Verdict {
		case Delivered:
			m.State = string(StateDelivered)
			m.DeliveredAt = o.now()
			m.Reason = ""
			rep.Delivered++
			err = o.db.UpdateFields(m, []string{Mutation_.State, Mutation_.DeliveredAt, Mutation_.Reason}, orm.Eq(Mutation_.Id, m.Id))
		case Rejected:
			m.State = string(StateRejected)
			m.Reason = res.Reason
			rep.Rejected++
			err = o.db.UpdateFields(m, []string{Mutation_.State, Mutation_.Reason}, orm.Eq(Mutation_.Id, m.Id))
		case Retry:
			fallthrough
		default:
			m.Attempts++
			delay, delayErr := o.retry.DelayAfter(m.Attempts)
			if delayErr != nil {
				o.mu.Unlock()
				return rep, delayErr
			}
			m.NextAttemptAt = o.now().Add(delay)

			if res.Verdict != Retry {
				m.Reason = reasonUnknownVerdict
			} else {
				m.Reason = res.Reason
			}

			err = o.db.UpdateFields(m, []string{Mutation_.State, Mutation_.Attempts, Mutation_.NextAttemptAt, Mutation_.Reason}, orm.Eq(Mutation_.Id, m.Id))
			o.mu.Unlock()

			rep.Blocked = true
			if err != nil {
				return rep, err
			}
			return rep, nil
		}
		o.mu.Unlock()

		if err != nil {
			return rep, err
		}
	}
}

const (
	firstRetryDelay   time.Duration = time.Second      // 1 s after the first failure
	longestRetryDelay time.Duration = 60 * time.Second // 60 s: the delay never grows past this
)

func (o *Outbox) RetryNow() error {
	o.mu.Lock()
	defer o.mu.Unlock()

	qb := o.db.Query(&Mutation{}).Where(Mutation_.State).Eq(string(StatePending))
	var list MutationList
	err := qb.ReadList(&list)
	if err != nil {
		return err
	}

	for _, m := range list {
		if m.NextAttemptAt != 0 {
			m.NextAttemptAt = 0
			err = o.db.UpdateFields(m, []string{Mutation_.NextAttemptAt}, orm.Eq(Mutation_.Id, m.Id))
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *Outbox) Pending() (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	qb := o.db.Query(&Mutation{}).Where(Mutation_.State).Eq(string(StatePending))
	var list MutationList
	err := qb.ReadList(&list)
	if err != nil {
		return 0, err
	}
	return len(list), nil
}

func (o *Outbox) Rejected() ([]Mutation, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	qb := o.db.Query(&Mutation{}).
		Where(Mutation_.State).Eq(string(StateRejected)).
		OrderBy(Mutation_.Seq).Asc()

	var list MutationList
	err := qb.ReadList(&list)
	if err != nil {
		return nil, err
	}

	res := make([]Mutation, len(list))
	for i, m := range list {
		res[i] = *m
	}
	return res, nil
}

func (o *Outbox) Dismiss(id string) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	m := &Mutation{}
	qb := o.db.Query(m).Where(Mutation_.Id).Eq(id).Limit(1)
	err := qb.ReadOne()
	if err != nil {
		if orm.IsNotFound(err) {
			return errOnlyRejected
		}
		return err
	}

	if m.State != string(StateRejected) {
		return errOnlyRejected
	}

	return o.db.Delete(m, orm.Eq(Mutation_.Id, id))
}

func (o *Outbox) Redeliver(since time.Nano) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	qb := o.db.Query(&Mutation{}).
		Where(Mutation_.State).Eq(string(StateDelivered)).
		Where(Mutation_.DeliveredAt).Gte(since)

	var list MutationList
	err := qb.ReadList(&list)
	if err != nil {
		return 0, err
	}

	for _, m := range list {
		m.State = string(StatePending)
		m.DeliveredAt = 0
		m.Attempts = 0
		m.NextAttemptAt = 0

		err = o.db.UpdateFields(m, []string{
			Mutation_.State,
			Mutation_.DeliveredAt,
			Mutation_.Attempts,
			Mutation_.NextAttemptAt,
		}, orm.Eq(Mutation_.Id, m.Id))

		if err != nil {
			return 0, err
		}
	}

	return len(list), nil
}

func (o *Outbox) Prune(before time.Nano) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	qb := o.db.Query(&Mutation{}).
		Where(Mutation_.State).Eq(string(StateDelivered)).
		Where(Mutation_.DeliveredAt).Lt(before)

	var list MutationList
	err := qb.ReadList(&list)
	if err != nil {
		return 0, err
	}

	for _, m := range list {
		err = o.db.Delete(m, orm.Eq(Mutation_.Id, m.Id))
		if err != nil {
			return 0, err
		}
	}

	return len(list), nil
}
