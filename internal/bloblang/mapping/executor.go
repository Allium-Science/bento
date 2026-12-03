package mapping

import (
	"errors"
	"fmt"
	"strings"

	"github.com/warpstreamlabs/bento/internal/bloblang/query"
	"github.com/warpstreamlabs/bento/internal/message"
	"github.com/warpstreamlabs/bento/internal/value"
)

// Message is an interface type to be given to a query function, it allows the
// function to resolve fields and metadata from a message.
type Message interface {
	Get(p int) *message.Part
	Len() int
}

//------------------------------------------------------------------------------

// LineAndColOf returns the line and column position of a tailing clip from an
// input.
func LineAndColOf(input, clip []rune) (line, col int) {
	char := len(input) - len(clip)

	lines := strings.Split(string(input), "\n")
	for ; line < len(lines); line++ {
		if char < (len(lines[line]) + 1) {
			break
		}
		char = char - len(lines[line]) - 1
	}

	return line + 1, char + 1
}

//------------------------------------------------------------------------------

// Executor is a parsed bloblang mapping that can be executed on a Bento
// message.
type Executor struct {
	annotation string
	input      []rune
	maps       map[string]query.Function
	statements []Statement

	maxMapStacks int
}

const defaultMaxMapStacks = 5000

// NewExecutor initialises a new mapping executor from a map of query functions,
// and a list of assignments to be executed on each mapping. The input parameter
// is an optional slice pointing to the parsed expression that created the
// executor.
func NewExecutor(annotation string, input []rune, maps map[string]query.Function, statements ...Statement) *Executor {
	return &Executor{
		annotation:   annotation,
		input:        input,
		maps:         maps,
		statements:   statements,
		maxMapStacks: defaultMaxMapStacks,
	}
}

// SetMaxMapRecursion configures the maximum recursion allowed for maps, if the
// execution of this mapping matches this number of recursive map calls the
// mapping will error out.
func (e *Executor) SetMaxMapRecursion(m int) {
	e.maxMapStacks = m
}

// Annotation returns a string annotation that describes the mapping executor.
func (e *Executor) Annotation() string {
	return e.annotation
}

// Maps returns any map definitions contained within the mapping.
func (e *Executor) Maps() map[string]query.Function {
	return e.maps
}

// QueryPart executes the bloblang mapping on a particular message index of a
// batch. The message is parsed as a JSON document in order to provide the
// mapping context. The result of the mapping is expected to be a boolean value
// at the root, this is not the case, or if any stage of the mapping fails to
// execute, an error is returned.
func (e *Executor) QueryPart(index int, msg Message) (bool, error) {
	newPart, err := e.MapPart(index, msg)
	if err != nil {
		return false, err
	}
	if newPart == nil {
		return false, errors.New("query mapping resulted in deleted message, expected a boolean value")
	}
	newValue, err := newPart.AsStructured()
	if err != nil {
		return false, err
	}
	if b, ok := newValue.(bool); ok {
		return b, nil
	}
	return false, value.NewTypeErrorFrom("mapping", newValue, value.TBool)
}

// MapPart executes the bloblang mapping on a particular message index of a
// batch. The message is parsed as a JSON document in order to provide the
// mapping context. Returns an error if any stage of the mapping fails to
// execute.
//
// A resulting mapped message part is returned, unless the mapping results in a
// value.Delete value, in which case nil is returned and the part should be
// discarded.
func (e *Executor) MapPart(index int, msg Message) (*message.Part, error) {
	return e.mapPart(nil, index, msg)
}

// MapOnto maps into an existing message part, where mappings are appended to
// the message rather than being used to construct a new message.
func (e *Executor) MapOnto(part *message.Part, index int, msg Message) (*message.Part, error) {
	return e.mapPart(part, index, msg)
}

// structuredParseErr describes why a message could not be referenced as
// structured data.
func structuredParseErr(err error) error {
	if errors.Is(err, message.ErrMessagePartNotExist) {
		return errors.New("message is empty")
	}
	return fmt.Errorf("parse as json: %w", err)
}

// explainNoContext replaces a missing context error with one that says why the
// message could not be referenced as structured data.
func explainNoContext(ctxErr query.ErrNoContext, parseErr error) error {
	if ctxErr.FieldName != "" {
		return fmt.Errorf("unable to reference message as structured (with 'this.%v'): %w", ctxErr.FieldName, parseErr)
	}
	return fmt.Errorf("unable to reference message as structured (with 'this'): %w", parseErr)
}

// lazyBatchPart resolves the structured form of a message of a batch on first
// use and remembers the outcome, so that a mapping which never reads the
// message body never pays for parsing it.
type lazyBatchPart struct {
	reference Message
	index     int
	valuePtr  *any
	parseErr  error
}

// ContextValue returns the structured form of the message, or nil if it could
// not be parsed.
func (l *lazyBatchPart) ContextValue() *any {
	if l.valuePtr == nil && l.parseErr == nil {
		if jObj, err := l.reference.Get(l.index).AsStructured(); err == nil {
			l.valuePtr = &jObj
		} else {
			l.parseErr = structuredParseErr(err)
		}
	}
	return l.valuePtr
}

// The metadata methods look the message up in the batch at the time of the read,
// which lets a lazyBatchPart stand in for the message as the metadata source
// without the message being looked up when the mapping never reads it.

func (l *lazyBatchPart) MetaSetMut(key string, value any) {
	l.reference.Get(l.index).MetaSetMut(key, value)
}

func (l *lazyBatchPart) MetaGetStr(key string) string {
	return l.reference.Get(l.index).MetaGetStr(key)
}

func (l *lazyBatchPart) MetaGetMut(key string) (any, bool) {
	return l.reference.Get(l.index).MetaGetMut(key)
}

func (l *lazyBatchPart) MetaDelete(key string) {
	l.reference.Get(l.index).MetaDelete(key)
}

func (l *lazyBatchPart) MetaIterMut(f func(k string, v any) error) error {
	return l.reference.Get(l.index).MetaIterMut(f)
}

func (l *lazyBatchPart) MetaIterStr(f func(k, v string) error) error {
	return l.reference.Get(l.index).MetaIterStr(f)
}

// execStatements runs each statement of the mapping in order and returns the
// first statement that failed along with its error.
func (e *Executor) execStatements(ctx query.FunctionContext, onto AssignmentContext) (Statement, error) {
	for _, stmt := range e.statements {
		if err := stmt.Execute(ctx, onto); err != nil {
			return stmt, err
		}
	}
	return nil, nil
}

// failedAssignment annotates the error of a failed statement with the line of
// the statement. When the statement tried to reference the message as
// structured data after parsing it had failed, the error says why.
func (e *Executor) failedAssignment(stmt Statement, err error, lazy *lazyBatchPart) error {
	var line int
	if len(e.input) > 0 && len(stmt.Input()) > 0 {
		line, _ = LineAndColOf(e.input, stmt.Input())
	}
	if ctxErr, ok := errors.AsType[query.ErrNoContext](err); ok && lazy.parseErr != nil {
		err = explainNoContext(ctxErr, lazy.parseErr)
	}
	return fmt.Errorf("failed assignment (line %v): %w", line, err)
}

func (e *Executor) mapPart(appendTo *message.Part, index int, reference Message) (*message.Part, error) {
	lazy := &lazyBatchPart{reference: reference, index: index}

	var newPart *message.Part
	var newValue any = value.Nothing(nil)

	if appendTo == nil {
		newPart = reference.Get(index).ShallowCopy()
	} else {
		newPart = appendTo
		if appendObj, err := appendTo.AsStructuredMut(); err == nil {
			newValue = appendObj
		}
	}

	vars := map[string]any{}

	if stmt, err := e.execStatements(query.FunctionContext{
		Maps:     e.maps,
		Vars:     vars,
		Index:    index,
		MsgBatch: reference,
		NewMeta:  newPart,
		NewValue: &newValue,
	}.WithValueFunc(lazy.ContextValue), AssignmentContext{
		Vars:  vars,
		Meta:  newPart,
		Value: &newValue,
	}); err != nil {
		return nil, e.failedAssignment(stmt, err, lazy)
	}

	switch newValue.(type) {
	case value.Delete:
		// Return nil (filter the message part)
		return nil, nil
	case value.Nothing:
		// Do not change the original contents
	default:
		switch t := newValue.(type) {
		case string:
			newPart.SetBytes([]byte(t))
		case []byte:
			newPart.SetBytes(t)
		default:
			newPart.SetStructuredMut(newValue)
		}
	}
	return newPart, nil
}

// QueryTargets returns a slice of all targets referenced by queries within the
// mapping.
func (e *Executor) QueryTargets(ctx query.TargetsContext) (query.TargetsContext, []query.TargetPath) {
	// Reset maps to our own.
	childCtx := ctx
	childCtx.Maps = e.maps

	var paths []query.TargetPath
	for _, stmt := range e.statements {
		_, tmpPaths := stmt.QueryTargets(childCtx)
		paths = append(paths, tmpPaths...)
	}

	return ctx, paths
}

// AssignmentTargets returns a slice of all targets assigned to by statements
// within the mapping.
func (e *Executor) AssignmentTargets() []TargetPath {
	var paths []TargetPath
	for _, stmt := range e.statements {
		paths = append(paths, stmt.AssignmentTargets()...)
	}
	return paths
}

// Exec this function with a context struct.
func (e *Executor) Exec(ctx query.FunctionContext) (any, error) {
	ctx, stackCount := ctx.IncrStackCount()
	if stackCount > e.maxMapStacks {
		return nil, &errStacks{annotation: e.annotation, maxStacks: e.maxMapStacks}
	}

	var newObj any = value.Nothing(nil)
	ctx.NewValue = &newObj

	for _, stmt := range e.statements {
		if err := stmt.Execute(ctx, AssignmentContext{
			Vars: ctx.Vars,
			// Meta: meta, Prevented for now due to .from(int)
			Value: &newObj,
		}); err != nil {
			return nil, formatExecErr(err, e.input, stmt.Input())
		}
	}

	return newObj, nil
}

// ExecValue executes the mapping from the perspective of a message of a batch
// and returns the resulting root value without building a message. The mapping
// can reference the message with `this` and read its metadata, the message
// being parsed as structured data only if the mapping reads it. Failures are
// reported as MapPart reports them. Metadata of the message cannot be assigned.
// Functions such as `from(n)` read other messages of the batch, whereas at the
// top level of the mapping `this` refers to the message at index.
func (e *Executor) ExecValue(index int, reference Message) (any, error) {
	lazy := &lazyBatchPart{reference: reference, index: index}

	var newValue any = value.Nothing(nil)
	vars := map[string]any{}

	if stmt, err := e.execStatements(query.FunctionContext{
		Maps:     e.maps,
		Vars:     vars,
		Index:    index,
		MsgBatch: reference,
		NewMeta:  lazy,
		NewValue: &newValue,
	}.WithValueFunc(lazy.ContextValue), AssignmentContext{
		Vars:  vars,
		Value: &newValue,
	}); err != nil {
		return nil, e.failedAssignment(stmt, err, lazy)
	}
	return newValue, nil
}

// ExecOnto a provided assignment context.
func (e *Executor) ExecOnto(ctx query.FunctionContext, onto AssignmentContext) error {
	for _, stmt := range e.statements {
		if err := stmt.Execute(ctx, onto); err != nil {
			return formatExecErr(err, e.input, stmt.Input())
		}
	}
	return nil
}

// ToBytes executes this function for a message of a batch and returns the
// result marshalled into a byte slice.
func (e *Executor) ToBytes(ctx query.FunctionContext) ([]byte, error) {
	v, err := e.Exec(ctx)
	if err != nil {
		return nil, err
	}
	return value.IToBytes(v), nil
}

// ToString executes this function for a message of a batch and returns the
// result marshalled into a string.
func (e *Executor) ToString(ctx query.FunctionContext) (string, error) {
	v, err := e.Exec(ctx)
	if err != nil {
		return "", err
	}
	return value.IToString(v), nil
}

//------------------------------------------------------------------------------

type failedAssignmentErr struct {
	line int
	err  error
}

func (f *failedAssignmentErr) Unwrap() error {
	return f.err
}

func (f *failedAssignmentErr) Error() string {
	return fmt.Sprintf("failed assignment (line %v): %v", f.line, f.err)
}

type errStacks struct {
	annotation string
	maxStacks  int
}

func (e *errStacks) Error() string {
	return fmt.Sprintf("entering %v exceeded maximum allowed stacks of %v, this could be due to unbounded recursion", e.annotation, e.maxStacks)
}

func formatExecErr(err error, input, stmtInput []rune) error {
	if u, ok := errors.AsType[*failedAssignmentErr](err); ok {
		return u
	}

	var line int
	if len(input) > 0 && len(stmtInput) > 0 {
		line, _ = LineAndColOf(input, stmtInput)
	}

	if e, ok := errors.AsType[*errStacks](err); ok {
		err = e
	}

	return &failedAssignmentErr{
		line: line,
		err:  err,
	}
}
