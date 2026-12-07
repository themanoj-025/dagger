package daggercmd

import (
	"context"
	"slices"
	"strings"
	"sync"

	"dagger.io/dagger/core"
	"github.com/dagger/dagger/core/artifact/flattening"
	"github.com/dagger/dagger/core/dagaddress"
	"github.com/dagger/dagger/engine/telemetryattrs"
	telemetry "github.com/dagger/otel-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type checkGroup struct {
	span      trace.Span
	mu        sync.Mutex
	remaining int
	failure   error
	check     bool
}

type checkGroupKey struct {
	workspace core.ID
	path      string
}

type checkGroups map[checkGroupKey]*checkGroup

func (item artifactExecutionItem) checkGroupKey() checkGroupKey {
	key := checkGroupKey{path: item.CheckGroup}
	if item.Workspace != nil {
		key.workspace = item.Workspace.ID
	}
	return key
}

func isMissingCheckGroupField(err error) bool {
	return artifactSchemaError(err, `Cannot query field "__checkGroup" on type "Artifact".`)
}

func newCheckGroups(ctx context.Context, items []artifactExecutionItem) checkGroups {
	var names []string
	for i := range items {
		item := &items[i]
		addr, err := dagaddress.Parse(item.URI)
		if err != nil || addr.Matrix == "" {
			continue
		}
		names = append(names, addr.Matrix)
		item.matrix = addr
		item.CheckGroup = ""
		if len(addr.Query) > 0 {
			item.CheckGroup = addr.Matrix
		}
	}
	labels := flattening.ShortenMatrixNames(names)
	groups := checkGroups{}
	for _, item := range items {
		if item.CheckGroup == "" {
			continue
		}
		key := item.checkGroupKey()
		group := groups[key]
		if group == nil {
			groupLabel := item.CheckGroup
			isCheck := item.matrix == nil || strings.HasPrefix(item.TypeURI, "dag+check://")
			attrs := []attribute.KeyValue{
				attribute.Bool(telemetry.UIRollUpLogsAttr, true),
				attribute.Bool(telemetry.UIRollUpSpansAttr, true),
			}
			identity := item.CheckGroup
			if item.matrix != nil {
				groupLabel = labels[item.matrix.Matrix]
				identity = "dag://#" + item.matrix.Matrix
			}
			if isCheck {
				attrs = append(attrs, attribute.String(telemetry.CheckNameAttr, identity), attribute.Bool(telemetryattrs.CheckCollectionGroupAttr, true))
			} else if slices.Contains(item.Directives, "generate") {
				attrs = append(attrs, attribute.String(telemetry.GeneratorNameAttr, identity))
			}
			_, span := Tracer().Start(ctx, groupLabel, trace.WithAttributes(attrs...))
			group = &checkGroup{span: span, check: isCheck}
			groups[key] = group
		}
		group.remaining++
	}
	return groups
}

func (g *checkGroup) context(ctx context.Context) context.Context {
	return trace.ContextWithSpan(ctx, g.span)
}

func (g *checkGroup) finish(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.remaining == 0 {
		return
	}
	if err != nil && g.failure == nil {
		g.failure = err
	}
	g.remaining--
	if g.remaining == 0 {
		g.end()
	}
}

func (g *checkGroup) end() {
	g.remaining = 0
	if g.check {
		g.span.SetAttributes(attribute.Bool(telemetry.CheckPassedAttr, g.failure == nil))
	}
	telemetry.EndWithCause(g.span, &g.failure)
}

func (groups checkGroups) close() {
	for _, group := range groups {
		group.mu.Lock()
		if group.remaining > 0 {
			// Fail-fast may cancel a queued item before its function is called.
			if group.failure == nil {
				group.failure = context.Canceled
			}
			group.end()
		}
		group.mu.Unlock()
	}
}
