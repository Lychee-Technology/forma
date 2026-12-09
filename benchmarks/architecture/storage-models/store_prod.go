package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/factory"
)

// prodStore is A-prod: the hybrid model through Forma's real EntityManager on
// the PostgreSQL engine with the federated tier off. It shares its physical
// layout, Setup and bulk Load with A-slice, so the two differ only in the
// validation, transform and SQL-generation layers above the tables.
type prodStore struct {
	*eavStore
	em  forma.EntityManager
	dir string
}

func (s *prodStore) Name() string { return "A-prod" }

// Open builds the EntityManager. It must run after Setup.
func (s *prodStore) Open(ctx context.Context) error {
	dir, err := SchemaDir(s.p)
	if err != nil {
		return err
	}
	s.dir = dir
	cfg := forma.DefaultConfig(nil)
	cfg.Database.TableNames.SchemaRegistry = "schema_registry"
	cfg.Database.TableNames.EAVData = tEAV
	cfg.Database.TableNames.EntityMain = tMain
	cfg.Database.TableNames.ChangeLog = tLog
	cfg.Entity.SchemaDirectory = dir
	reg, err := factory.NewFileSchemaRegistryContext(ctx, s.pool, "schema_registry", dir)
	if err != nil {
		return fmt.Errorf("load schema registry from %s: %w", dir, err)
	}
	cfg.SchemaRegistry = reg
	s.em, err = factory.NewEntityManagerWithConfigContext(ctx, cfg, s.pool)
	if err != nil {
		return fmt.Errorf("build EntityManager: %w", err)
	}
	return nil
}

const rfc3339Millis = "2006-01-02T15:04:05.000Z"

func apiScalar(v Val) any {
	switch v.K {
	case KText, KUUID:
		return v.S
	case KNum:
		return v.F
	case KBool:
		return v.I != 0
	case KTime:
		return time.UnixMilli(v.I).UTC().Format(rfc3339Millis)
	}
	return v.I
}

func apiValue(v AttrValue) any {
	switch v.Shape {
	case List:
		out := make([]any, len(v.List))
		for i, el := range v.List {
			out[i] = apiScalar(el)
		}
		return out
	case ObjList:
		out := make([]any, len(v.Objs))
		for i, o := range v.Objs {
			m := make(map[string]any, len(o))
			for f, fv := range o {
				m[f] = apiScalar(fv)
			}
			out[i] = m
		}
		return out
	}
	return apiScalar(v.Sc)
}

func apiData(attrs map[string]AttrValue) map[string]any {
	out := make(map[string]any, len(attrs))
	for k, v := range attrs {
		out[k] = apiValue(v)
	}
	return out
}

// scalarFromAPI reads a value the EntityManager returned.
func scalarFromAPI(k Kind, raw any) (Val, error) {
	switch x := raw.(type) {
	case string:
		if k == KTime {
			t, err := time.Parse(time.RFC3339Nano, x)
			return Val{K: k, I: t.UnixMilli()}, err
		}
		return Val{K: k, S: x}, nil
	case uuid.UUID:
		return Val{K: k, S: x.String()}, nil
	case time.Time:
		return Val{K: k, I: x.UnixMilli()}, nil
	case bool:
		if x {
			return Val{K: k, I: 1}, nil
		}
		return Val{K: k}, nil
	case float64:
		if k == KNum {
			return Val{K: k, F: x}, nil
		}
		return Val{K: k, I: int64(x)}, nil
	case int64:
		if k == KNum {
			return Val{K: k, F: float64(x)}, nil
		}
		return Val{K: k, I: x}, nil
	case int, int16, int32:
		i, _ := strconv.ParseInt(fmt.Sprint(x), 10, 64)
		return Val{K: k, I: i}, nil
	case json.Number:
		if k == KNum {
			f, err := x.Float64()
			return Val{K: k, F: f}, err
		}
		i, err := x.Int64()
		return Val{K: k, I: i}, err
	}
	return Val{}, fmt.Errorf("API value of type %T is not a %s", raw, k)
}

func (s *prodStore) entityFromAPI(rec *forma.DataRecord) (Entity, error) {
	e := Entity{ID: rec.RowID.String(), Attrs: map[string]AttrValue{}}
	for name, raw := range rec.Attributes {
		a, ok := s.p.ByName[name]
		if !ok {
			return e, fmt.Errorf("record %s has unknown attribute %q", e.ID, name)
		}
		v := AttrValue{Shape: a.Shape}
		var err error
		switch a.Shape {
		case Scalar:
			v.Sc, err = scalarFromAPI(a.Kind, raw)
		case List:
			v.List = []Val{}
			list, _ := raw.([]any)
			for _, el := range list {
				var sv Val
				if sv, err = scalarFromAPI(a.Kind, el); err != nil {
					break
				}
				v.List = append(v.List, sv)
			}
		case ObjList:
			list, _ := raw.([]any)
			for _, el := range list {
				o := map[string]Val{}
				m, _ := el.(map[string]any)
				for f := range a.Fields {
					if fr, present := m[a.Fields[f].Name]; present {
						if o[a.Fields[f].Name], err = scalarFromAPI(a.Fields[f].Kind, fr); err != nil {
							break
						}
					}
				}
				v.Objs = append(v.Objs, o)
			}
		}
		if err != nil {
			return e, fmt.Errorf("attribute %s of record %s: %w", name, e.ID, err)
		}
		e.Attrs[name] = v
	}
	return e, nil
}

func mapAPIError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, forma.ErrNotFound):
		return ErrNotFound
	case errors.Is(err, forma.ErrUniqueConflict):
		return ErrConflict
	}
	return err
}

func ident(id string) forma.EntityIdentifier {
	return forma.EntityIdentifier{SchemaName: SchemaName, RowID: uuid.MustParse(id)}
}

// Create goes through EntityManager.Create with a caller-supplied row id.
func (s *prodStore) Create(ctx context.Context, e Entity) error {
	_, err := s.em.Create(ctx, &forma.EntityOperation{EntityIdentifier: ident(e.ID), Type: forma.OperationCreate, Data: apiData(e.Attrs)})
	return mapAPIError(err)
}

// Get goes through EntityManager.Get.
func (s *prodStore) Get(ctx context.Context, id string) (Entity, error) {
	rid := uuid.MustParse(id)
	rec, err := s.em.Get(ctx, &forma.QueryRequest{SchemaName: SchemaName, RowID: &rid})
	if err != nil {
		return Entity{}, mapAPIError(err)
	}
	if rec == nil {
		return Entity{}, ErrNotFound
	}
	return s.entityFromAPI(rec)
}

// Update goes through EntityManager.Update, with forma.Unset for removals.
func (s *prodStore) Update(ctx context.Context, id string, set map[string]AttrValue, unset []string) error {
	op := &forma.EntityOperation{EntityIdentifier: ident(id), Type: forma.OperationUpdate, Updates: apiData(set)}
	for _, name := range unset {
		op.UpdateOps = append(op.UpdateOps, forma.Unset(name))
	}
	_, err := s.em.Update(ctx, op)
	return mapAPIError(err)
}

// Delete goes through EntityManager.Delete.
func (s *prodStore) Delete(ctx context.Context, id string) error {
	return mapAPIError(s.em.Delete(ctx, &forma.EntityOperation{EntityIdentifier: ident(id), Type: forma.OperationDelete}))
}

// BatchCreate goes through an atomic EntityManager.BatchCreate.
func (s *prodStore) BatchCreate(ctx context.Context, es []Entity) error {
	batch := &forma.BatchOperation{Atomic: true}
	for _, e := range es {
		batch.Operations = append(batch.Operations, forma.EntityOperation{EntityIdentifier: ident(e.ID), Type: forma.OperationCreate, Data: apiData(e.Attrs)})
	}
	res, err := s.em.BatchCreate(ctx, batch)
	if err != nil {
		return mapAPIError(err)
	}
	if len(res.Failed) > 0 {
		if res.Failed[0].Code == "unique_conflict" || res.Failed[0].Code == "conflict" {
			return ErrConflict
		}
		return fmt.Errorf("atomic batch create failed: %s (%s)", res.Failed[0].Error, res.Failed[0].Code)
	}
	return nil
}

var apiOps = map[string]string{"eq": "equals", "gte": "gte", "lte": "lte"}

// Query goes through EntityManager.Query on the PostgreSQL route.
func (s *prodStore) Query(ctx context.Context, q Query) (QueryResult, error) {
	req := &forma.QueryRequest{SchemaName: SchemaName, Page: 1, ItemsPerPage: q.Limit}
	if len(q.Filters) > 0 {
		and := &forma.CompositeCondition{Logic: forma.LogicAnd}
		for _, f := range q.Filters {
			and.Conditions = append(and.Conditions, &forma.KvCondition{Attr: f.Attr, Value: apiOps[f.Op] + ":" + fmt.Sprint(apiScalar(f.V))})
		}
		req.Condition = and
	}
	if q.Sort != "" {
		order := forma.SortOrderAsc
		if q.Desc {
			order = forma.SortOrderDesc
		}
		req.Sort = []forma.OrderBy{{Attribute: q.Sort, SortOrder: order}}
	}
	res, err := s.em.Query(ctx, req)
	if err != nil {
		return QueryResult{}, fmt.Errorf("query %s through EntityManager: %w", q.Name, err)
	}
	out := QueryResult{Total: res.TotalRecords}
	for _, rec := range res.Data {
		out.IDs = append(out.IDs, rec.RowID.String())
	}
	return out, nil
}

// Export is not measured at this layer: Forma's export is the CDC flusher,
// which needs the S3 tier. A-slice mirrors its PostgreSQL reads.
func (s *prodStore) Export(context.Context, func(Entity) error) error { return ErrUnsupported }
