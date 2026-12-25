package storetest

import (
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/boatkit-io/restream/pkg/binarystreams"
	"github.com/boatkit-io/restream/pkg/restream"
	"github.com/stretchr/testify/assert"
)

// @restream.fields
// @restream.partials
type TestState struct {
	// MAXFIELD(4)
	MapPtrTest    map[uint8]*TestMapData `restream:",fID=1"`
	BaseField     string                 `restream:",fID=2"`
	BaseStruct    TestMapData            `restream:",fID=3"`
	BaseStructPtr *TestMapData           `restream:",fID=4"`
}

// @restream.fields
// @restream.partials
type TestMapData struct {
	// MAXFIELD(2)
	Number uint   `restream:",fID=1"`
	Data   []byte `restream:",fID=2"`
}

// @restream.fields
// @restream.partials
type TestPrimitiveOptionalState struct {
	// MAXFIELD(2)
	Primitive uint32  `restream:",fID=1"`
	Optional  *uint32 `restream:",fID=2"`
}

type TestStore struct {
	Sd *restream.StoreData[TestState, *TestState, *TestStatePartial]
}

func (s *TestStore) GetName() string {
	return "test"
}
func (s *TestStore) GetStoreData() restream.StoreDataBase {
	return s.Sd
}
func (s *TestStore) GetStoreType() restream.StoreType {
	return restream.StoreTypeDeviceWithRelay
}
func (s *TestStore) SubscribeToField(field []any, callback any) {
	s.Sd.SubscribeToField(field, callback)
}

func TestSetField(t *testing.T) {
	state := TestState{
		MapPtrTest: make(map[uint8]*TestMapData),
	}
	store := TestStore{}

	store.Sd = restream.NewStoreData[TestState, *TestState, *TestStatePartial](&store, &state)
	assert.NotNil(t, store.Sd)
	assert.Equal(t, "test", store.GetName())

	assert.Equal(t, "", state.BaseField)
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("hi")})
	assert.Equal(t, "hi", state.BaseField)

	assert.Equal(t, uint(0), state.BaseStruct.Number)
	store.Sd.ApplyPartial(&TestStatePartial{
		BaseStruct: (&restream.PartialValue[TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(4))})})
	assert.Equal(t, uint(4), state.BaseStruct.Number)
	store.Sd.ApplyPartial(&TestStatePartial{
		BaseStructPtr: (&restream.PartialValue[*TestMapData, *TestMapDataPartial]{}).
			SetWhole(restream.Ptr(&TestMapData{Number: 5}))})
	assert.Equal(t, uint(5), state.BaseStructPtr.Number)

	td := TestMapData{Number: 6}
	store.Sd.ApplyPartial(&TestStatePartial{MapPtrTest: restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().Set(5, &td)})
	assert.Equal(t, uint(6), state.MapPtrTest[5].Number)
}

func TestStoreDataBuffersUpdateCallbacks(t *testing.T) {
	const bufferDuration = 50 * time.Millisecond
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreDataWithOptions[TestState, *TestState, *TestStatePartial](
		&store,
		&state,
		restream.StoreDataOptions{OutputBufferDuration: bufferDuration},
	)

	var callbackCount atomic.Int32
	partials := make(chan *TestStatePartial, 2)
	var callbackFields [][]any
	store.Sd.AddCallback(func(_ string, fields [][]any, partial restream.Partial) {
		callbackCount.Add(1)
		callbackFields = fields
		partials <- partial.(*TestStatePartial)
	})
	baseFieldValues := make(chan string, 2)
	store.SubscribeToField([]any{TestStateFieldIDBaseField}, func(value string) {
		baseFieldValues <- value
	})

	firstValue := "first"
	store.Sd.ApplyPartial(&TestStatePartial{
		BaseField: &firstValue,
		BaseStruct: (&restream.PartialValue[TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(4))}),
	})
	if state.BaseField != "first" || state.BaseStruct.Number != 4 {
		t.Fatalf("state after first ApplyPartial = %+v, want immediate mutation", state)
	}
	firstValue = "mutated after apply"

	secondValue := "second"
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: &secondValue})
	if state.BaseField != "second" {
		t.Fatalf("state after second ApplyPartial = %+v, want immediate latest value", state)
	}
	secondValue = "also mutated after apply"
	if callbackCount.Load() != 0 {
		t.Fatalf("callback count before buffer expires = %d, want 0", callbackCount.Load())
	}

	var partial *TestStatePartial
	select {
	case partial = <-partials:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for buffered StoreData callback")
	}
	if callbackCount.Load() != 1 {
		t.Fatalf("callback count after buffer expires = %d, want 1", callbackCount.Load())
	}
	if partial.BaseField == nil || *partial.BaseField != "second" {
		t.Fatalf("buffered BaseField = %v, want detached latest value second", partial.BaseField)
	}
	if partial.BaseStruct == nil {
		t.Fatal("buffered partial omitted BaseStruct update")
	}
	assert.ElementsMatch(t, [][]any{
		{TestStateFieldIDBaseField},
		{TestStateFieldIDBaseStruct, TestMapDataFieldIDNumber},
	}, callbackFields)

	select {
	case value := <-baseFieldValues:
		if value != "second" {
			t.Fatalf("field subscription value = %q, want second", value)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for buffered field subscription")
	}
}

func TestStoreDataBufferedConcurrentAppliesPreserveLatestPartial(t *testing.T) {
	const (
		applyCount     = 100
		bufferDuration = 50 * time.Millisecond
	)
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreDataWithOptions[TestState, *TestState, *TestStatePartial](
		&store,
		&state,
		restream.StoreDataOptions{OutputBufferDuration: bufferDuration},
	)

	partials := make(chan *TestStatePartial, applyCount)
	store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
		partials <- partial.(*TestStatePartial)
	})

	done := make(chan struct{}, applyCount)
	for value := range applyCount {
		go func() {
			store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr(string(rune(value + 1)))})
			done <- struct{}{}
		}()
	}
	for range applyCount {
		<-done
	}
	latestState := state.BaseField

	select {
	case partial := <-partials:
		if partial.BaseField == nil || *partial.BaseField != latestState {
			t.Fatalf("buffered value = %v, want latest state %q", partial.BaseField, latestState)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for concurrent buffered StoreData callback")
	}
}

func TestStoreDataOutputWorkerPreservesOrderWithoutBlockingApply(t *testing.T) {
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreData[TestState, *TestState, *TestStatePartial](&store, &state)

	callbackStarted := make(chan struct{})
	releaseCallback := make(chan struct{})
	callbackValues := make(chan string, 2)
	fieldValues := make(chan string, 2)
	store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
		value := *partial.(*TestStatePartial).BaseField
		callbackValues <- value
		if value == "first" {
			close(callbackStarted)
			<-releaseCallback
		}
	})
	store.SubscribeToField([]any{TestStateFieldIDBaseField}, func(value string) {
		fieldValues <- value
	})

	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("first")})
	select {
	case <-callbackStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first output callback")
	}

	secondApplied := make(chan struct{})
	go func() {
		store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("second")})
		close(secondApplied)
	}()
	select {
	case <-secondApplied:
	case <-time.After(time.Second):
		t.Fatal("second ApplyPartial blocked on the downstream callback")
	}
	close(releaseCallback)
	if !store.Sd.WaitForOutputIdle(time.Second) {
		t.Fatal("timed out waiting for ordered outputs")
	}

	assert.Equal(t, "second", state.BaseField)
	assert.Equal(t, "first", <-callbackValues)
	assert.Equal(t, "second", <-callbackValues)
	assert.Equal(t, "first", <-fieldValues)
	assert.Equal(t, "second", <-fieldValues)
}

func TestStoreDataOutputWorkerBacksOffGatheringUnderPressure(t *testing.T) {
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreDataWithOptions[TestState, *TestState, *TestStatePartial](
		&store,
		&state,
		restream.StoreDataOptions{
			MaxOutputBufferDuration: 40 * time.Millisecond,
		},
	)

	callbackStarted := make(chan struct{})
	releaseCallback := make(chan struct{})
	store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
		if *partial.(*TestStatePartial).BaseField == "blocked" {
			close(callbackStarted)
			<-releaseCallback
		}
	})
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("blocked")})
	select {
	case <-callbackStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocking output callback")
	}
	for i := range 8 {
		store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr(string(rune('a' + i)))})
	}

	pressured := store.Sd.GetOutputStats(time.Now().Add(2 * time.Second))
	assert.Equal(t, 9, pressured.QueueDepth)
	assert.GreaterOrEqual(t, pressured.OldestQueuedAge, 2*time.Second)
	time.Sleep(275 * time.Millisecond)
	close(releaseCallback)
	if !store.Sd.WaitForOutputIdle(time.Second) {
		t.Fatal("timed out waiting for gathered outputs")
	}

	recovered := store.Sd.GetOutputStats(time.Now())
	assert.Zero(t, recovered.QueueDepth)
	assert.GreaterOrEqual(t, recovered.MaxQueueDepth, 9)
	assert.True(t, recovered.AdaptiveGathering)
	assert.Greater(t, recovered.EffectiveBufferDuration, time.Duration(0))
	assert.Greater(t, recovered.AdaptiveBackoffCount, uint64(0))
}

func TestStoreDataOutputStatsMeasureGatheringAndHandling(t *testing.T) {
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreDataWithOptions[TestState, *TestState, *TestStatePartial](
		&store,
		&state,
		restream.StoreDataOptions{OutputBufferDuration: 20 * time.Millisecond},
	)
	store.Sd.AddCallback(func(_ string, _ [][]any, _ restream.Partial) {
		time.Sleep(10 * time.Millisecond)
	})

	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("first")})
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("second")})
	if !store.Sd.WaitForOutputIdle(time.Second) {
		t.Fatal("timed out waiting for measured output")
	}

	stats := store.Sd.GetOutputStats(time.Now())
	assert.Equal(t, uint64(2), stats.EnqueuedOutputCount)
	assert.Equal(t, uint64(2), stats.ProcessedOutputCount)
	assert.Equal(t, uint64(1), stats.EmittedBatchCount)
	assert.Equal(t, 2, stats.MaxBatchSize)
	assert.GreaterOrEqual(t, stats.TotalQueueDelay, 20*time.Millisecond)
	assert.GreaterOrEqual(t, stats.TotalHandlingTime, 10*time.Millisecond)
}

func TestStoreDataOutputWorkerSurvivesCallbackPanic(t *testing.T) {
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreData[TestState, *TestState, *TestStatePartial](&store, &state)

	var calls atomic.Int32
	store.Sd.AddCallback(func(_ string, _ [][]any, _ restream.Partial) {
		if calls.Add(1) == 1 {
			panic("expected test panic")
		}
	})
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("first")})
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("second")})
	if !store.Sd.WaitForOutputIdle(time.Second) {
		t.Fatal("worker stopped after callback panic")
	}
	assert.Equal(t, int32(2), calls.Load())
}

func TestStoreDataSubscribersDoNotReceiveOutputQueuedBeforeSubscription(t *testing.T) {
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreData[TestState, *TestState, *TestStatePartial](&store, &state)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
		if *partial.(*TestStatePartial).BaseField == "blocking" {
			close(firstStarted)
			<-releaseFirst
		}
	})
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("blocking")})
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocking callback")
	}
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("queued before subscription")})

	callbackValues := make(chan string, 2)
	fieldValues := make(chan string, 2)
	store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
		callbackValues <- *partial.(*TestStatePartial).BaseField
	})
	store.SubscribeToField([]any{TestStateFieldIDBaseField}, func(value string) {
		fieldValues <- value
	})

	close(releaseFirst)
	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("after subscription")})
	if !store.Sd.WaitForOutputIdle(time.Second) {
		t.Fatal("timed out waiting for subscription-boundary outputs")
	}

	assert.Equal(t, "after subscription", <-callbackValues)
	assert.Equal(t, "after subscription", <-fieldValues)
	select {
	case value := <-callbackValues:
		t.Fatalf("late callback received extra value %q", value)
	default:
	}
	select {
	case value := <-fieldValues:
		t.Fatalf("late field subscription received extra value %q", value)
	default:
	}
}

func TestStoreDataGatheringDoesNotCrossSubscriptionBoundary(t *testing.T) {
	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	store := TestStore{}
	store.Sd = restream.NewStoreDataWithOptions[TestState, *TestState, *TestStatePartial](
		&store,
		&state,
		restream.StoreDataOptions{OutputBufferDuration: 50 * time.Millisecond},
	)

	store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("before subscription")})

	partials := make(chan *TestStatePartial, 2)
	store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
		partials <- partial.(*TestStatePartial)
	})
	baseFieldValues := make(chan string, 1)
	store.SubscribeToField([]any{TestStateFieldIDBaseField}, func(value string) {
		baseFieldValues <- value
	})

	store.Sd.ApplyPartial(&TestStatePartial{
		BaseStruct: (&restream.PartialValue[TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(7))}),
	})
	if !store.Sd.WaitForOutputIdle(time.Second) {
		t.Fatal("timed out waiting for gathered subscription-boundary outputs")
	}

	partial := <-partials
	assert.Nil(t, partial.BaseField)
	assert.NotNil(t, partial.BaseStruct)
	select {
	case value := <-baseFieldValues:
		t.Fatalf("late field subscription received pre-subscription value %q", value)
	default:
	}
}

func TestGeneratedPartialCanClearOptionalPrimitivePointer(t *testing.T) {
	originalOptional := uint32(2)
	state := TestPrimitiveOptionalState{
		Primitive: 1,
		Optional:  &originalOptional,
	}

	partial := &TestPrimitiveOptionalStatePartial{
		Primitive: restream.Ptr(uint32(3)),
	}

	optionalField := reflect.ValueOf(partial).Elem().FieldByName("Optional")
	if optionalField.Type() == reflect.TypeFor[**uint32]() {
		var cleared *uint32
		optionalField.Set(reflect.ValueOf(&cleared))
	} else {
		t.Logf("generated optional partial field has type %s; want **uint32 so nil can mean absent and *nil can mean clear",
			optionalField.Type())
		optionalField.Set(reflect.Zero(optionalField.Type()))
	}

	b, err := restream.SerializeToBytes(partial, nil)
	assert.NoError(t, err)

	var decoded TestPrimitiveOptionalStatePartial
	assert.NoError(t, decoded.Deserialize(binarystreams.NewReaderFromBytes(b), nil))

	fields := decoded.ApplyTo(&state)

	assert.Equal(t, uint32(3), state.Primitive)
	assert.Nil(t, state.Optional, "applying an explicit clear partial should nil the optional pointer field")
	assert.Equal(t, [][]any{{TestPrimitiveOptionalStateFieldIDPrimitive}, {TestPrimitiveOptionalStateFieldIDOptional}}, fields)
}

func TestGeneratedApplyPrunesUnchangedFieldsFromPartial(t *testing.T) {
	state := TestC{A: 1, B: 2}
	partial := &TestCPartial{A: restream.Ptr(1), B: restream.Ptr(3)}
	before, err := restream.SerializeToBytes(partial, nil)
	assert.NoError(t, err)

	fields := partial.ApplyTo(&state)
	after, err := restream.SerializeToBytes(partial, nil)
	assert.NoError(t, err)

	assert.Equal(t, TestC{A: 1, B: 3}, state)
	assert.Equal(t, [][]any{{TestCFieldIDB}}, fields)
	assert.Nil(t, partial.A)
	assert.NotNil(t, partial.B)
	assert.Less(t, len(after), len(before))
}

func TestGeneratedApplyPrunesRecursivelyEmptyNestedPartials(t *testing.T) {
	state := TestA{A: TestB{A: TestC{A: 1, B: 2}}}
	leaf := &TestCPartial{A: restream.Ptr(1), B: restream.Ptr(2)}
	partial := &TestAPartial{A: (&restream.PartialValue[TestB, *TestBPartial]{}).
		ApplyPartial(&TestBPartial{A: (&restream.PartialValue[TestC, *TestCPartial]{}).ApplyPartial(leaf)})}

	fields := partial.ApplyTo(&state)

	assert.Empty(t, fields)
	assert.Nil(t, leaf.A)
	assert.Nil(t, leaf.B)
	assert.Nil(t, partial.A)
}

func TestStoreDataCallbackReceivesPrunedGeneratedPartial(t *testing.T) {
	state := TestState{BaseField: "same", BaseStruct: TestMapData{Number: 1}}
	store := &TestStore{}
	store.Sd = restream.NewStoreData[TestState, *TestState, *TestStatePartial](store, &state)
	var callbackPartial *TestStatePartial
	store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
		callbackPartial = partial.(*TestStatePartial)
	})

	partial := &TestStatePartial{
		BaseField: restream.Ptr("same"),
		BaseStruct: (&restream.PartialValue[TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(2))}),
	}
	store.Sd.ApplyPartial(partial)
	assert.True(t, store.Sd.WaitForOutputIdle(time.Second))

	assert.Equal(t, partial, callbackPartial)
	assert.Nil(t, callbackPartial.BaseField)
	assert.NotNil(t, callbackPartial.BaseStruct)
	assert.Equal(t, uint(2), state.BaseStruct.Number)
}

func TestGeneratedCollectionPartialPrunesEmptyNestedModification(t *testing.T) {
	state := map[uint8]*TestMapData{5: {Number: 5}}
	partial := restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().
		ApplyPartial(5, &TestMapDataPartial{Number: restream.Ptr(uint(5))})

	fields := partial.ApplyTo(&state)

	assert.Empty(t, fields)
	assert.False(t, partial.PruneAgainst(&state))
}

func TestGeneratedStateCloneDeepCopiesContainers(t *testing.T) {
	original := &TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: {Number: 5, Data: []byte{1, 2}},
		},
		BaseField:     "base",
		BaseStruct:    TestMapData{Number: 6, Data: []byte{3, 4}},
		BaseStructPtr: &TestMapData{Number: 7, Data: []byte{5, 6}},
	}

	cloned := original.RestreamClone()

	original.MapPtrTest[5].Number = 50
	original.MapPtrTest[5].Data[0] = 9
	original.MapPtrTest[6] = &TestMapData{Number: 60}
	original.BaseStruct.Number = 70
	original.BaseStruct.Data[0] = 8
	original.BaseStructPtr.Number = 80
	original.BaseStructPtr.Data[0] = 7

	assert.Equal(t, uint(5), cloned.MapPtrTest[5].Number)
	assert.Equal(t, []byte{1, 2}, cloned.MapPtrTest[5].Data)
	assert.Nil(t, cloned.MapPtrTest[6])
	assert.Equal(t, uint(6), cloned.BaseStruct.Number)
	assert.Equal(t, []byte{3, 4}, cloned.BaseStruct.Data)
	assert.Equal(t, uint(7), cloned.BaseStructPtr.Number)
	assert.Equal(t, []byte{5, 6}, cloned.BaseStructPtr.Data)
}

func TestGeneratedPartialForFieldsClonesCapturedValues(t *testing.T) {
	original := &TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: {Number: 5, Data: []byte{1, 2}},
		},
		BaseStruct:    TestMapData{Number: 6, Data: []byte{3, 4}},
		BaseStructPtr: &TestMapData{Number: 7, Data: []byte{5, 6}},
	}

	partialRaw, exists := original.PartialForFields([][]any{
		{TestStateFieldIDMapPtrTest, uint8(5)},
		{TestStateFieldIDBaseStruct},
		{TestStateFieldIDBaseStructPtr},
	})
	assert.True(t, exists)

	original.MapPtrTest[5].Number = 50
	original.MapPtrTest[5].Data[0] = 9
	original.BaseStruct.Number = 60
	original.BaseStruct.Data[0] = 8
	original.BaseStructPtr.Number = 70
	original.BaseStructPtr.Data[0] = 7

	var target TestState
	partialRaw.(*TestStatePartial).ApplyTo(&target)

	assert.Equal(t, uint(5), target.MapPtrTest[5].Number)
	assert.Equal(t, []byte{1, 2}, target.MapPtrTest[5].Data)
	assert.Equal(t, uint(6), target.BaseStruct.Number)
	assert.Equal(t, []byte{3, 4}, target.BaseStruct.Data)
	assert.Equal(t, uint(7), target.BaseStructPtr.Number)
	assert.Equal(t, []byte{5, 6}, target.BaseStructPtr.Data)
}

func TestGeneratedPartialFilterToFields(t *testing.T) {
	mapValueFive := &TestMapData{Number: 5}
	mapValueSix := &TestMapData{Number: 6}
	partial := &TestStatePartial{
		MapPtrTest: restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().
			Set(5, mapValueFive).
			Set(6, mapValueSix),
		BaseField: restream.Ptr("unused"),
		BaseStruct: (&restream.PartialValue[TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(9))}),
	}

	filteredMapPartial, ok := restream.FilterPartialToFields(partial, [][]any{{TestStateFieldIDMapPtrTest, uint8(5)}})
	assert.True(t, ok)
	mapState := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	fields := filteredMapPartial.ApplyTo(&mapState)
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest, uint8(5)}}, fields)
	assert.Equal(t, mapValueFive, mapState.MapPtrTest[5])
	assert.Nil(t, mapState.MapPtrTest[6])
	assert.Empty(t, mapState.BaseField)

	filteredStructPartial, ok := restream.FilterPartialToFields(partial, [][]any{{TestStateFieldIDBaseStruct, TestMapDataFieldIDNumber}})
	assert.True(t, ok)
	structState := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	fields = filteredStructPartial.ApplyTo(&structState)
	assert.Equal(t, [][]any{{TestStateFieldIDBaseStruct, TestMapDataFieldIDNumber}}, fields)
	assert.Equal(t, uint(9), structState.BaseStruct.Number)
	assert.Empty(t, structState.MapPtrTest)
	assert.Empty(t, structState.BaseField)
}

func TestWholeCollectionApplyReturnsOnlyBroadField(t *testing.T) {
	modMapPartial := restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().
		SetWhole(map[uint8]*TestMapData{
			5: {Number: 5},
			6: {Number: 6},
		})
	modMapState := map[uint8]*TestMapData{}
	assert.Equal(t, [][]any{{}}, modMapPartial.ApplyTo(&modMapState))

	mapPartial := restream.NewPartialMap[uint8, uint]().
		SetWhole(map[uint8]uint{
			5: 5,
			6: 6,
		})
	mapState := map[uint8]uint{}
	assert.Equal(t, [][]any{{}}, mapPartial.ApplyTo(&mapState))

	modArrayPartial := restream.NewPartialModArray[*TestMapData, *TestMapDataPartial]().
		SetWhole([]*TestMapData{{Number: 5}, {Number: 6}})
	modArrayState := []*TestMapData{}
	assert.Equal(t, [][]any{{}}, modArrayPartial.ApplyTo(&modArrayState))

	arrayPartial := restream.NewPartialArray[uint]().
		SetWhole([]uint{5, 6})
	arrayState := []uint{}
	assert.Equal(t, [][]any{{}}, arrayPartial.ApplyTo(&arrayState))
}

func TestWholePartialFieldPathCascadesToNarrowSubscription(t *testing.T) {
	mapValueFive := &TestMapData{Number: 5}
	mapValueSix := &TestMapData{Number: 6}
	wholePartial := &TestStatePartial{
		MapPtrTest: restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().
			SetWhole(map[uint8]*TestMapData{
				5: mapValueFive,
				6: mapValueSix,
			}),
	}

	wholeState := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	fields := wholePartial.ApplyTo(&wholeState)
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest}}, fields)
	assert.True(t, restream.FieldPathAffectsSubscription(fields[0], []any{TestStateFieldIDMapPtrTest, uint8(5)}))

	filteredPartial, ok := restream.FilterPartialToFields(wholePartial, [][]any{{TestStateFieldIDMapPtrTest, uint8(5)}})
	assert.True(t, ok)
	filteredState := TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: {Number: 1},
			6: {Number: 2},
		},
	}
	fields = filteredPartial.ApplyTo(&filteredState)
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest, uint8(5)}}, fields)
	assert.Equal(t, mapValueFive, filteredState.MapPtrTest[5])
	assert.Equal(t, uint(2), filteredState.MapPtrTest[6].Number)

	deletePartial, ok := restream.FilterPartialToFields(wholePartial, [][]any{{TestStateFieldIDMapPtrTest, uint8(7)}})
	assert.True(t, ok)
	deleteState := TestState{MapPtrTest: map[uint8]*TestMapData{7: {Number: 7}}}
	fields = deletePartial.ApplyTo(&deleteState)
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest, uint8(7)}}, fields)
	assert.Nil(t, deleteState.MapPtrTest[7])
}

func TestFieldPathAffectsSubscriptionCascadesBothDirections(t *testing.T) {
	assert.True(t, restream.FieldPathAffectsSubscription([]any{}, []any{TestStateFieldIDMapPtrTest, uint8(5)}))
	assert.True(t, restream.FieldPathAffectsSubscription([]any{TestStateFieldIDMapPtrTest}, []any{TestStateFieldIDMapPtrTest, uint8(5)}))
	assert.True(t, restream.FieldPathAffectsSubscription(
		[]any{TestStateFieldIDMapPtrTest, uint8(5), TestMapDataFieldIDNumber},
		[]any{TestStateFieldIDMapPtrTest, uint8(5)},
	))
	assert.True(t, restream.FieldPathAffectsSubscription([]any{TestStateFieldIDMapPtrTest, uint8(5)}, []any{TestStateFieldIDMapPtrTest}))
	assert.False(t, restream.FieldPathAffectsSubscription([]any{TestStateFieldIDMapPtrTest, uint8(6)}, []any{TestStateFieldIDMapPtrTest, uint8(5)}))
	assert.False(t, restream.FieldPathAffectsSubscription([]any{TestStateFieldIDBaseStruct}, []any{TestStateFieldIDMapPtrTest, uint8(5)}))

	assert.Equal(t, "1%&5%&1", restream.SubscriptionKeyFromFieldPath([]any{TestStateFieldIDMapPtrTest, uint8(5), TestMapDataFieldIDNumber}))
	assert.Equal(t, []any{"1", "5", "1"}, restream.FieldPathFromSubscriptionKey("~1%&1%&5%&1"))
	assert.Equal(t, [][]any{{}}, restream.ChildFieldsForFieldID([][]any{{TestMapDataFieldIDNumber}}, TestMapDataFieldIDNumber))
}

func TestStoreRegistryCanonicalizesFieldIDSubscriptionKeys(t *testing.T) {
	state := &TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: {Number: 42},
		},
	}
	store := &TestStore{}
	store.Sd = restream.NewStoreData[TestState, *TestState, *TestStatePartial](store, state)
	registry, err := restream.NewStoreRegistry([]restream.Store{store})
	assert.NoError(t, err)

	var transitions []string
	registry.SubscribeToStoreSubscriptions(func(_ string, key string, subscribed bool) {
		transitions = append(transitions, key+":"+map[bool]string{true: "start", false: "stop"}[subscribed])
	})

	fieldIDKey := restream.SubscriptionKeyFromFieldIDPath([]any{1, uint8(5), 1})
	assert.Equal(t, "~1%&1%&5%&1", fieldIDKey)
	assert.NoError(t, registry.ListeningToStoreKey(store.GetName(), fieldIDKey, restream.AccessLevelPublic))

	keys, err := registry.GetActiveStoreSubscriptionKeys(store.GetName())
	assert.NoError(t, err)
	assert.Equal(t, []string{"~1%&1%&5%&1"}, keys)
	activity, active, err := registry.GetStoreSubscriptionActivity(store.GetName(), fieldIDKey)
	assert.NoError(t, err)
	assert.True(t, active)
	assert.Equal(t, 1, activity.ReferenceCount)
	assert.Equal(t, []string{"~1%&1%&5%&1:start"}, transitions)

	serializable, exists, err := registry.GetPartialSnapshotForSubscriptionKey(
		store.GetName(),
		fieldIDKey,
		restream.AccessLevelPublic,
	)
	assert.NoError(t, err)
	assert.True(t, exists)
	partial, ok := serializable.(*TestStatePartial)
	assert.True(t, ok)
	partialState := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest, uint8(5), TestMapDataFieldIDNumber}}, partial.ApplyTo(&partialState))
	assert.Equal(t, uint(42), partialState.MapPtrTest[5].Number)

	assert.NoError(t, registry.StopListeningToStoreKey(store.GetName(), fieldIDKey))
	assert.Equal(t, []string{
		"~1%&1%&5%&1:start",
		"~1%&1%&5%&1:stop",
	}, transitions)
}

func TestRelayStoreProvidesKeyedInitialPartial(t *testing.T) {
	mapValueFive := &TestMapData{Number: 5}
	mapValueSix := &TestMapData{Number: 6}
	relayStore := restream.NewRelayStore[TestState, *TestState, *TestStatePartial]("relay-test", &TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: mapValueFive,
			6: mapValueSix,
		},
		BaseField: "unused",
	}, restream.AccessLevelPublic)

	partial := getRelayStorePartialForKey(t, relayStore, "~1%&1%&5")

	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	fields := partial.ApplyTo(&state)
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest, uint8(5)}}, fields)
	assert.Equal(t, mapValueFive, state.MapPtrTest[5])
	assert.Nil(t, state.MapPtrTest[6])
	assert.Empty(t, state.BaseField)
}

func TestRelayStoreKeyedInitialPartialDeletesMissingMapKey(t *testing.T) {
	relayStore := restream.NewRelayStore[TestState, *TestState, *TestStatePartial]("relay-test", &TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: {Number: 5},
		},
	}, restream.AccessLevelPublic)

	partial := getRelayStorePartialForKey(t, relayStore, "~1%&1%&7")

	state := TestState{MapPtrTest: map[uint8]*TestMapData{
		7: {Number: 7},
	}}
	fields := partial.ApplyTo(&state)
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest, uint8(7)}}, fields)
	assert.Nil(t, state.MapPtrTest[7])
	assert.Equal(t, uint(0), state.BaseStruct.Number)
}

func TestRelayStoreKeyedInitialPartialSupportsNestedMapValue(t *testing.T) {
	relayStore := restream.NewRelayStore[TestState, *TestState, *TestStatePartial]("relay-test", &TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: {Number: 5, Data: []byte{1, 2, 3}},
			6: {Number: 6},
		},
		BaseField: "unused",
	}, restream.AccessLevelPublic)

	partial := getRelayStorePartialForKey(t, relayStore, "~1%&1%&5%&1")

	state := TestState{MapPtrTest: map[uint8]*TestMapData{}}
	fields := partial.ApplyTo(&state)
	assert.Equal(t, [][]any{{TestStateFieldIDMapPtrTest, uint8(5), TestMapDataFieldIDNumber}}, fields)
	assert.Equal(t, uint(5), state.MapPtrTest[5].Number)
	assert.Empty(t, state.MapPtrTest[5].Data)
	assert.Nil(t, state.MapPtrTest[6])
	assert.Empty(t, state.BaseField)
}

func TestGeneratedStatePartialForFieldsSupportsNestedStructValues(t *testing.T) {
	state := &TestState{
		BaseField:     "unused",
		BaseStruct:    TestMapData{Number: 9, Data: []byte{1, 2, 3}},
		BaseStructPtr: &TestMapData{Number: 11, Data: []byte{4, 5, 6}},
	}

	baseStructPartial, exists := state.PartialForFields([][]any{{TestStateFieldIDBaseStruct, TestMapDataFieldIDNumber}})
	assert.True(t, exists)
	baseStructTarget := TestState{}
	fields := baseStructPartial.ApplyTo(&baseStructTarget)
	assert.Equal(t, [][]any{{TestStateFieldIDBaseStruct, TestMapDataFieldIDNumber}}, fields)
	assert.Equal(t, uint(9), baseStructTarget.BaseStruct.Number)
	assert.Empty(t, baseStructTarget.BaseStruct.Data)
	assert.Empty(t, baseStructTarget.BaseField)

	ptrPartial, exists := state.PartialForFields([][]any{{TestStateFieldIDBaseStructPtr, TestMapDataFieldIDNumber}})
	assert.True(t, exists)
	ptrTarget := TestState{}
	fields = ptrPartial.ApplyTo(&ptrTarget)
	assert.Equal(t, [][]any{{TestStateFieldIDBaseStructPtr, TestMapDataFieldIDNumber}}, fields)
	if assert.NotNil(t, ptrTarget.BaseStructPtr) {
		assert.Equal(t, uint(11), ptrTarget.BaseStructPtr.Number)
		assert.Empty(t, ptrTarget.BaseStructPtr.Data)
	}
}

func TestGeneratedStatePartialForFieldsClearsNilPointerForNestedPath(t *testing.T) {
	state := &TestState{}
	partial, exists := state.PartialForFields([][]any{{TestStateFieldIDBaseStructPtr, TestMapDataFieldIDNumber}})
	assert.True(t, exists)

	target := TestState{BaseStructPtr: &TestMapData{Number: 22}}
	fields := partial.ApplyTo(&target)
	assert.Equal(t, [][]any{{TestStateFieldIDBaseStructPtr}}, fields)
	assert.Nil(t, target.BaseStructPtr)
}

func TestGeneratedStatePartialForFieldsSupportsArrayIndexes(t *testing.T) {
	state := &TestArrayState{
		Numbers:  []uint{3, 5, 8},
		Items:    []TestMapData{{Number: 1}, {Number: 2, Data: []byte{9}}},
		PtrItems: []*TestMapData{nil, {Number: 4, Data: []byte{7}}},
	}

	numberPartial, exists := state.PartialForFields([][]any{{TestArrayStateFieldIDNumbers, "2"}})
	assert.True(t, exists)
	numberTarget := TestArrayState{}
	fields := numberPartial.ApplyTo(&numberTarget)
	assert.Equal(t, [][]any{{TestArrayStateFieldIDNumbers, 2}}, fields)
	assert.Equal(t, []uint{0, 0, 8}, numberTarget.Numbers)

	itemPartial, exists := state.PartialForFields([][]any{{TestArrayStateFieldIDItems, "1", TestMapDataFieldIDNumber}})
	assert.True(t, exists)
	itemTarget := TestArrayState{}
	fields = itemPartial.ApplyTo(&itemTarget)
	assert.Equal(t, [][]any{{TestArrayStateFieldIDItems, 1, TestMapDataFieldIDNumber}}, fields)
	assert.Len(t, itemTarget.Items, 2)
	assert.Equal(t, uint(2), itemTarget.Items[1].Number)
	assert.Empty(t, itemTarget.Items[1].Data)

	nilPtrPartial, exists := state.PartialForFields([][]any{{TestArrayStateFieldIDPtrItems, "0", TestMapDataFieldIDNumber}})
	assert.True(t, exists)
	nilPtrTarget := TestArrayState{PtrItems: []*TestMapData{{Number: 99}}}
	fields = nilPtrPartial.ApplyTo(&nilPtrTarget)
	assert.Equal(t, [][]any{{TestArrayStateFieldIDPtrItems, 0}}, fields)
	assert.Nil(t, nilPtrTarget.PtrItems[0])
}

func TestRelayStoreForwardsKeyedSubscriptionLifecycle(t *testing.T) {
	relayStore := restream.NewRelayStore[TestState, *TestState, *TestStatePartial](
		"relay-test",
		&TestState{},
		restream.AccessLevelPublic,
	)

	var calls []string
	relayStore.SetKeySubscriptionForwarder(func(storeName string, key string, subscribe bool) {
		action := "unsubscribe"
		if subscribe {
			action = "subscribe"
		}
		calls = append(calls, action+":"+storeName+":"+key)
	})

	relayStore.SubscriptionStartedForKey("~1%&1%&a")
	relayStore.SubscriptionStartedForKey("~1%&1%&a")
	relayStore.SubscriptionStartedForKey("~1%&1%&b")
	assert.Equal(t, []string{"~1%&1%&a", "~1%&1%&b"}, relayStore.ActiveSubscriptionKeys())
	assert.Equal(t, []string{
		"subscribe:relay-test:~1%&1%&a",
		"subscribe:relay-test:~1%&1%&b",
	}, calls)

	relayStore.SubscriptionEndedForKey("~1%&1%&a")
	assert.Equal(t, []string{"~1%&1%&a", "~1%&1%&b"}, relayStore.ActiveSubscriptionKeys())
	assert.Equal(t, 2, len(calls))

	relayStore.SubscriptionEndedForKey("~1%&1%&a")
	relayStore.SubscriptionEndedForKey("~1%&1%&missing")
	relayStore.SubscriptionEndedForKey("~1%&1%&b")
	assert.Empty(t, relayStore.ActiveSubscriptionKeys())
	assert.Equal(t, []string{
		"subscribe:relay-test:~1%&1%&a",
		"subscribe:relay-test:~1%&1%&b",
		"unsubscribe:relay-test:~1%&1%&a",
		"unsubscribe:relay-test:~1%&1%&b",
	}, calls)
}

func TestRelayStoreMergedPartialMatchesSequentialPartialReplay(t *testing.T) {
	sequentialState := relayStoreMergeBaseState()
	sequentialStore := restream.NewRelayStore[TestState, *TestState, *TestStatePartial](
		"relay-test",
		&sequentialState,
		restream.AccessLevelPublic,
	)
	applyRelayStorePartial(t, sequentialStore, relayStoreMergeFirstPartial())
	applyRelayStorePartial(t, sequentialStore, relayStoreMergeSecondPartial())

	mergedState := relayStoreMergeBaseState()
	mergedStore := restream.NewRelayStore[TestState, *TestState, *TestStatePartial](
		"relay-test",
		&mergedState,
		restream.AccessLevelPublic,
	)
	mergedPartial := relayStoreMergeFirstPartial()
	relayStoreMergeSecondPartial().MergeOntoPartial(mergedPartial)
	applyRelayStorePartial(t, mergedStore, mergedPartial)

	assert.Equal(t, sequentialState, mergedState)
	assert.Equal(t, "second", mergedState.BaseField)
	assert.Equal(t, uint(55), mergedState.MapPtrTest[5].Number)
	assert.Nil(t, mergedState.MapPtrTest[6])
	assert.Equal(t, uint(75), mergedState.MapPtrTest[7].Number)
	assert.Nil(t, mergedState.MapPtrTest[8])
	assert.Equal(t, uint(90), mergedState.MapPtrTest[9].Number)
	assert.Equal(t, uint(12), mergedState.BaseStruct.Number)
	assert.Equal(t, uint(22), mergedState.BaseStructPtr.Number)
}

func TestRelayStoreMergedPartialFieldPathsCoverMergedChanges(t *testing.T) {
	state := relayStoreMergeBaseState()
	relayStore := restream.NewRelayStore[TestState, *TestState, *TestStatePartial](
		"relay-test",
		&state,
		restream.AccessLevelPublic,
	)

	var callbackFields [][]any
	relayStore.GetStoreData().AddCallback(func(_ string, fields [][]any, _ restream.Partial) {
		callbackFields = fields
	})

	mergedPartial := relayStoreMergeFirstPartial()
	relayStoreMergeSecondPartial().MergeOntoPartial(mergedPartial)
	applyRelayStorePartial(t, relayStore, mergedPartial)
	assert.True(t, relayStore.GetStoreData().(restream.StoreDataOutputWaiter).WaitForOutputIdle(time.Second))

	assert.ElementsMatch(t, [][]any{
		{TestStateFieldIDMapPtrTest, uint8(5), TestMapDataFieldIDNumber},
		{TestStateFieldIDMapPtrTest, uint8(6)},
		{TestStateFieldIDMapPtrTest, uint8(7)},
		{TestStateFieldIDMapPtrTest, uint8(8)},
		{TestStateFieldIDMapPtrTest, uint8(9)},
		{TestStateFieldIDBaseField},
		{TestStateFieldIDBaseStruct, TestMapDataFieldIDNumber},
		{TestStateFieldIDBaseStructPtr},
	}, callbackFields)
}

func relayStoreMergeBaseState() TestState {
	return TestState{
		MapPtrTest: map[uint8]*TestMapData{
			5: {Number: 1},
			6: {Number: 2},
			8: {Number: 8},
		},
		BaseField:     "start",
		BaseStruct:    TestMapData{Number: 10},
		BaseStructPtr: &TestMapData{Number: 20},
	}
}

func relayStoreMergeFirstPartial() *TestStatePartial {
	return &TestStatePartial{
		MapPtrTest: restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().
			ApplyPartial(5, &TestMapDataPartial{Number: restream.Ptr(uint(50))}).
			Set(7, &TestMapData{Number: 70}).
			Set(8, &TestMapData{Number: 80}).
			Delete(9),
		BaseField: restream.Ptr("first"),
		BaseStruct: (&restream.PartialValue[TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(11))}),
		BaseStructPtr: (&restream.PartialValue[*TestMapData, *TestMapDataPartial]{}).
			SetWhole(restream.Ptr(&TestMapData{Number: 21})),
	}
}

func relayStoreMergeSecondPartial() *TestStatePartial {
	return &TestStatePartial{
		MapPtrTest: restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().
			ApplyPartial(5, &TestMapDataPartial{Number: restream.Ptr(uint(55))}).
			Delete(6).
			ApplyPartial(7, &TestMapDataPartial{Number: restream.Ptr(uint(75))}).
			Delete(8).
			Set(9, &TestMapData{Number: 90}),
		BaseField: restream.Ptr("second"),
		BaseStruct: (&restream.PartialValue[TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(12))}),
		BaseStructPtr: (&restream.PartialValue[*TestMapData, *TestMapDataPartial]{}).
			ApplyPartial(&TestMapDataPartial{Number: restream.Ptr(uint(22))}),
	}
}

func applyRelayStorePartial(t *testing.T, relayStore *restream.RelayStore[TestState, *TestState, *TestStatePartial], partial *TestStatePartial) {
	t.Helper()
	partialBytes, err := restream.SerializeToBytes(partial, nil)
	assert.NoError(t, err)
	assert.NoError(t, relayStore.GetStoreData().DecodeAndApplyPartial(partialBytes))
}

func getRelayStorePartialForKey(
	t *testing.T,
	relayStore *restream.RelayStore[TestState, *TestState, *TestStatePartial],
	key string,
) *TestStatePartial {
	t.Helper()
	provider, ok := relayStore.GetStoreData().(interface {
		GetSerializedPartialForSubscriptionKey(string) ([]byte, bool, error)
	})
	assert.True(t, ok)
	partialBytes, exists, err := provider.GetSerializedPartialForSubscriptionKey(key)
	assert.NoError(t, err)
	assert.True(t, exists)

	var partial TestStatePartial
	assert.NoError(t, partial.Deserialize(binarystreams.NewReaderFromBytes(partialBytes), nil))
	return &partial
}

// @restream.fields
// @restream.partials
type TestA struct {
	// MAXFIELD(2)
	A TestB `restream:",fID=1"`
	B TestB `restream:",fID=2"`
}

// @restream.fields
// @restream.partials
type TestB struct {
	// MAXFIELD(2)
	A TestC `restream:",fID=1"`
	B TestC `restream:",fID=2"`
}

// @restream.fields
// @restream.partials
type TestC struct {
	// MAXFIELD(2)
	A int `restream:",fID=1"`
	B int `restream:",fID=2"`
}

// @restream.fields
// @restream.partials
type TestArrayState struct {
	// MAXFIELD(3)
	Numbers  []uint         `restream:",fID=1"`
	Items    []TestMapData  `restream:",fID=2"`
	PtrItems []*TestMapData `restream:",fID=3"`
}

type TestAStore struct {
	Sd *restream.StoreData[TestA, *TestA, *TestAPartial] `json:"sd"`
}

func (s *TestAStore) GetName() string {
	return "test"
}
func (s *TestAStore) GetStoreData() restream.StoreDataBase {
	return s.Sd
}
func (s *TestAStore) GetStoreType() restream.StoreType {
	return restream.StoreTypeDeviceWithRelay
}
func (s *TestAStore) SubscribeToField(field []any, callback any) {
	s.Sd.SubscribeToField(field, callback)
}

func TestSubs(t *testing.T) {
	state := TestA{}
	store := TestAStore{}
	store.Sd = restream.NewStoreData[TestA, *TestA, *TestAPartial](&store, &state)

	assert.Panics(t, func() {
		store.Sd.SubscribeToField([]any{TestAFieldIDA}, func([]any, any) {})
	})

	aCalls := 0
	var lastACall *TestB
	store.Sd.SubscribeToField([]any{TestAFieldIDA}, func(_ []any, d TestB) {
		aCalls++
		lastACall = &d
	})
	bCalls := 0
	var lastBCall *TestC
	store.Sd.SubscribeToField([]any{TestAFieldIDA, TestBFieldIDA}, func(_ []any, d TestC) {
		bCalls++
		lastBCall = &d
	})
	cCalls := 0
	var lastCCall *int
	store.Sd.SubscribeToField([]any{TestAFieldIDA, TestBFieldIDA, TestCFieldIDA}, func(_ []any, d int) {
		cCalls++
		lastCCall = &d
	})
	aabCalled := false
	store.Sd.SubscribeToField([]any{TestAFieldIDA, TestBFieldIDA, TestCFieldIDB}, func(_ []any) {
		aabCalled = true
	})
	aab2Called := false
	store.Sd.SubscribeToField([]any{TestAFieldIDA, TestBFieldIDA, TestCFieldIDB}, func() {
		aab2Called = true
	})

	assert.Equal(t, 0, aCalls)
	assert.Equal(t, (*TestB)(nil), lastACall)
	assert.Equal(t, 0, bCalls)
	assert.Equal(t, (*TestC)(nil), lastBCall)
	assert.Equal(t, 0, cCalls)
	assert.Equal(t, (*int)(nil), lastCCall)
	assert.False(t, aabCalled)
	assert.False(t, aab2Called)
	store.Sd.ApplyPartial(&TestAPartial{A: (&restream.PartialValue[TestB, *TestBPartial]{}).
		ApplyPartial(&TestBPartial{A: (&restream.PartialValue[TestC, *TestCPartial]{}).
			SetWhole(&TestC{A: 1})})})
	assert.True(t, store.Sd.WaitForOutputIdle(time.Second))
	assert.Equal(t, 1, aCalls)
	assert.Equal(t, &TestB{A: TestC{A: 1}}, lastACall)
	assert.Equal(t, 1, bCalls)
	assert.Equal(t, &TestC{A: 1}, lastBCall)
	assert.Equal(t, 1, cCalls)
	assert.Equal(t, restream.Ptr(1), lastCCall)
	assert.True(t, aabCalled)
	assert.True(t, aab2Called)
	store.Sd.ApplyPartial(&TestAPartial{A: (&restream.PartialValue[TestB, *TestBPartial]{}).
		ApplyPartial(&TestBPartial{A: (&restream.PartialValue[TestC, *TestCPartial]{}).
			ApplyPartial(&TestCPartial{B: restream.Ptr(2)})})})
	assert.True(t, store.Sd.WaitForOutputIdle(time.Second))
	assert.Equal(t, 2, aCalls)
	assert.Equal(t, &TestB{A: TestC{A: 1, B: 2}}, lastACall)
	assert.Equal(t, 2, bCalls)
	assert.Equal(t, &TestC{A: 1, B: 2}, lastBCall)
	assert.Equal(t, 1, cCalls)
	store.Sd.ApplyPartial(&TestAPartial{A: (&restream.PartialValue[TestB, *TestBPartial]{}).
		ApplyPartial(&TestBPartial{A: (&restream.PartialValue[TestC, *TestCPartial]{}).
			SetWhole(&TestC{A: 3, B: 4})})})
	assert.True(t, store.Sd.WaitForOutputIdle(time.Second))
	assert.Equal(t, 3, aCalls)
	assert.Equal(t, &TestB{A: TestC{A: 3, B: 4}}, lastACall)
	assert.Equal(t, 3, bCalls)
	assert.Equal(t, &TestC{A: 3, B: 4}, lastBCall)
	assert.Equal(t, 2, cCalls)
	assert.Equal(t, restream.Ptr(3), lastCCall)
	store.Sd.ApplyPartial(&TestAPartial{A: (&restream.PartialValue[TestB, *TestBPartial]{}).
		ApplyPartial(&TestBPartial{B: (&restream.PartialValue[TestC, *TestCPartial]{}).
			SetWhole(&TestC{A: 5, B: 6})})})
	assert.True(t, store.Sd.WaitForOutputIdle(time.Second))
	assert.Equal(t, 4, aCalls)
	assert.Equal(t, &TestB{A: TestC{A: 3, B: 4}, B: TestC{A: 5, B: 6}}, lastACall)
	assert.Equal(t, 3, bCalls)
	assert.Equal(t, 2, cCalls)
	store.Sd.ApplyPartial(&TestAPartial{A: (&restream.PartialValue[TestB, *TestBPartial]{}).
		SetWhole(&TestB{A: TestC{A: 7, B: 8}, B: TestC{A: 9, B: 10}})})
	assert.True(t, store.Sd.WaitForOutputIdle(time.Second))
	assert.Equal(t, 5, aCalls)
	assert.Equal(t, &TestB{A: TestC{A: 7, B: 8}, B: TestC{A: 9, B: 10}}, lastACall)
	assert.Equal(t, 4, bCalls)
	assert.Equal(t, &TestC{A: 7, B: 8}, lastBCall)
	assert.Equal(t, 3, cCalls)
	assert.Equal(t, restream.Ptr(7), lastCCall)
	store.Sd.ApplyPartial(&TestAPartial{B: (&restream.PartialValue[TestB, *TestBPartial]{}).SetWhole(&TestB{})})
	assert.True(t, store.Sd.WaitForOutputIdle(time.Second))
	assert.Equal(t, 5, aCalls)
	assert.Equal(t, 4, bCalls)
	assert.Equal(t, 3, cCalls)
}

func TestStoreRegistryDecode(t *testing.T) {
	tstate := &TestState{
		MapPtrTest: make(map[uint8]*TestMapData),
	}
	ts := &TestStore{}
	assert.Equal(t, "test", ts.GetName())
	ts.Sd = restream.NewStoreData[TestState, *TestState, *TestStatePartial](ts, tstate)
	assert.NotNil(t, ts.Sd)
	sl := []restream.Store{
		ts,
	}
	sr, err := restream.NewStoreRegistry(sl)
	assert.NoError(t, err)

	tstate2 := &TestState{
		BaseField: "hi2",
		BaseStruct: TestMapData{
			Number: 2,
		},
	}

	w, b := binarystreams.NewMemoryWriter()
	err = tstate2.Serialize(w, nil)
	assert.NoError(t, err)
	err = w.Flush()
	assert.NoError(t, err)
	err = sr.SetFullStateToStore("test", b.Bytes())
	assert.NoError(t, err)

	assert.Equal(t, "hi2", tstate.BaseField)
	assert.Equal(t, uint(2), tstate.BaseStruct.Number)

	tsp := &TestStatePartial{
		BaseField: restream.Ptr("hi3"),
	}
	bb, err := restream.SerializeToBytes(tsp, nil)
	assert.NoError(t, err)

	err = sr.ApplyPartialToStore("test", bb)
	assert.NoError(t, err)

	assert.Equal(t, "hi3", tstate.BaseField)
}

func TestStoreDataPreservesUpdatesAcrossSubscriptionSnapshots(t *testing.T) {
	for _, kind := range []string{"full", "keyed"} {
		t.Run(kind, func(t *testing.T) {
			state := TestState{BaseField: "original", MapPtrTest: map[uint8]*TestMapData{}}
			store := TestStore{}
			store.Sd = restream.NewStoreDataWithOptions[TestState, *TestState, *TestStatePartial](
				&store, &state, restream.StoreDataOptions{OutputBufferDuration: 20 * time.Millisecond},
			)
			// Hold the worker while a subscriber takes its initial snapshot between
			// two writes. The writes cancel out only for observers of the old state.
			started, release := make(chan struct{}), make(chan struct{})
			var latest string
			store.Sd.AddCallback(func(_ string, _ [][]any, partial restream.Partial) {
				if value := partial.(*TestStatePartial).BaseField; value != nil {
					latest = *value
					return
				}
				close(started)
				<-release
			})
			store.Sd.ApplyPartial(&TestStatePartial{
				MapPtrTest: restream.NewPartialModMap[uint8, *TestMapData, *TestMapDataPartial]().Set(1, &TestMapData{Number: 1}),
			})
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("output worker did not start")
			}

			store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("intermediate")})
			if kind == "full" {
				snapshot, err := store.Sd.GetFullStateSnapshot()
				assert.NoError(t, err)
				assert.Equal(t, "intermediate", snapshot.(*TestState).BaseField)
			} else {
				key := restream.SubscriptionKeyFromFieldIDPath([]any{TestStateFieldIDBaseField})
				snapshot, ok, err := store.Sd.GetPartialSnapshotForSubscriptionKey(key)
				assert.NoError(t, err)
				assert.True(t, ok)
				assert.Equal(t, "intermediate", *snapshot.(*TestStatePartial).BaseField)
			}
			store.Sd.ApplyPartial(&TestStatePartial{BaseField: restream.Ptr("original")})
			close(release)
			if !store.Sd.WaitForOutputIdle(time.Second) {
				t.Fatal("output did not drain")
			}
			assert.Equal(t, "original", latest, "the new subscriber needs the value restored after its snapshot")
		})
	}
}
