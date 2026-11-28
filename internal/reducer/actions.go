package reducer

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// allActionTypes lists every action type of AHP 1.1.0, as declared by
// ahptypes v1.1.0.
var allActionTypes = []ahptypes.ActionType{
	ahptypes.ActionTypeRootAgentsChanged, ahptypes.ActionTypeRootActiveSessionsChanged,
	ahptypes.ActionTypeSessionReady, ahptypes.ActionTypeSessionCreationFailed,
	ahptypes.ActionTypeSessionChatAdded, ahptypes.ActionTypeSessionChatRemoved,
	ahptypes.ActionTypeSessionChatUpdated, ahptypes.ActionTypeSessionChatsReordered,
	ahptypes.ActionTypeSessionDefaultChatChanged, ahptypes.ActionTypeChatTurnStarted,
	ahptypes.ActionTypeChatDelta, ahptypes.ActionTypeChatResponsePart,
	ahptypes.ActionTypeChatToolCallStart, ahptypes.ActionTypeChatToolCallDelta,
	ahptypes.ActionTypeChatToolCallReady, ahptypes.ActionTypeChatToolCallConfirmed,
	ahptypes.ActionTypeChatToolCallComplete, ahptypes.ActionTypeChatToolCallResultConfirmed,
	ahptypes.ActionTypeChatToolCallContentChanged, ahptypes.ActionTypeChatToolCallAuthRequired,
	ahptypes.ActionTypeChatToolCallAuthResolved, ahptypes.ActionTypeChatTurnComplete,
	ahptypes.ActionTypeChatTurnCancelled, ahptypes.ActionTypeChatError,
	ahptypes.ActionTypeChatTurnResume, ahptypes.ActionTypeChatActivityChanged,
	ahptypes.ActionTypeChatBackgroundWorkSet, ahptypes.ActionTypeChatBackgroundWorkRemoved,
	ahptypes.ActionTypeChatMovableChanged, ahptypes.ActionTypeChatChangesetsChanged,
	ahptypes.ActionTypeChatCanvasesChanged, ahptypes.ActionTypeCanvasStateChanged,
	ahptypes.ActionTypeChatWorkingDirectorySet, ahptypes.ActionTypeChatWorkingDirectoryRemoved,
	ahptypes.ActionTypeSessionTitleChanged, ahptypes.ActionTypeChatUsage,
	ahptypes.ActionTypeChatReasoning, ahptypes.ActionTypeSessionServerToolsChanged,
	ahptypes.ActionTypeSessionActiveClientSet, ahptypes.ActionTypeSessionActiveClientRemoved,
	ahptypes.ActionTypeSessionWorkingDirectorySet, ahptypes.ActionTypeSessionWorkingDirectoryRemoved,
	ahptypes.ActionTypeSessionWorkingDirectoryReplaced, ahptypes.ActionTypeSessionInputNeededSet,
	ahptypes.ActionTypeSessionInputNeededRemoved, ahptypes.ActionTypeChatPendingMessageSet,
	ahptypes.ActionTypeChatPendingMessageRemoved, ahptypes.ActionTypeChatQueuedMessagesReordered,
	ahptypes.ActionTypeChatDraftChanged, ahptypes.ActionTypeChatIsReadChanged,
	ahptypes.ActionTypeChatIsArchivedChanged, ahptypes.ActionTypeChatConfigChanged,
	ahptypes.ActionTypeChatMoved, ahptypes.ActionTypeChatInputRequested,
	ahptypes.ActionTypeChatInputAnswerChanged, ahptypes.ActionTypeChatInputCompleted,
	ahptypes.ActionTypeSessionCustomizationsChanged, ahptypes.ActionTypeSessionCustomizationToggled,
	ahptypes.ActionTypeSessionCustomizationUpdated, ahptypes.ActionTypeSessionCustomizationRemoved,
	ahptypes.ActionTypeSessionMcpServerStateChanged, ahptypes.ActionTypeSessionMcpServerStartRequested,
	ahptypes.ActionTypeSessionMcpServerStopRequested, ahptypes.ActionTypeSessionMcpServerBackgroundRequested,
	ahptypes.ActionTypeChatTruncated, ahptypes.ActionTypeChatTurnsLoaded,
	ahptypes.ActionTypeSessionIsReadChanged, ahptypes.ActionTypeSessionIsArchivedChanged,
	ahptypes.ActionTypeSessionActivityChanged, ahptypes.ActionTypeSessionChangesetsChanged,
	ahptypes.ActionTypeSessionConfigChanged, ahptypes.ActionTypeSessionMetaChanged,
	ahptypes.ActionTypeChangesetStatusChanged, ahptypes.ActionTypeChangesetFileSet,
	ahptypes.ActionTypeChangesetFileRemoved, ahptypes.ActionTypeChangesetFilesReviewChanged,
	ahptypes.ActionTypeChangesetContentChanged, ahptypes.ActionTypeChangesetOperationsChanged,
	ahptypes.ActionTypeChangesetOperationStatusChanged, ahptypes.ActionTypeChangesetCleared,
	ahptypes.ActionTypeAnnotationsSet, ahptypes.ActionTypeAnnotationsUpdated,
	ahptypes.ActionTypeAnnotationsRemoved, ahptypes.ActionTypeAnnotationsEntrySet,
	ahptypes.ActionTypeAnnotationsEntryRemoved, ahptypes.ActionTypeRootTerminalsChanged,
	ahptypes.ActionTypeRootConfigChanged, ahptypes.ActionTypeTerminalData,
	ahptypes.ActionTypeTerminalInput, ahptypes.ActionTypeTerminalResized,
	ahptypes.ActionTypeTerminalClaimed, ahptypes.ActionTypeTerminalTitleChanged,
	ahptypes.ActionTypeTerminalCwdChanged, ahptypes.ActionTypeTerminalExited,
	ahptypes.ActionTypeTerminalCleared, ahptypes.ActionTypeTerminalCommandDetectionAvailable,
	ahptypes.ActionTypeTerminalCommandExecuted, ahptypes.ActionTypeTerminalCommandFinished,
	ahptypes.ActionTypeResourceWatchChanged, ahptypes.ActionTypeAutomationCreateRequested,
	ahptypes.ActionTypeAutomationUpdateRequested, ahptypes.ActionTypeAutomationSet,
	ahptypes.ActionTypeAutomationRemoved, ahptypes.ActionTypeAutomationRunLifecycleChanged,
	ahptypes.ActionTypeAutomationRunSessionSet, ahptypes.ActionTypeAutomationRunSessionRemoved,
	ahptypes.ActionTypeAutomationRunPrimarySessionChanged, ahptypes.ActionTypeAutomationRunCancelRequested,
}

// clientDispatchable is the IS_CLIENT_DISPATCHABLE table of
// types/action-origin.generated.ts at spec/v1.1.0: the action types a client
// may send with dispatchAction. Every other type is server-only.
var clientDispatchable = map[ahptypes.ActionType]bool{
	ahptypes.ActionTypeRootConfigChanged:                   true,
	ahptypes.ActionTypeSessionTitleChanged:                 true,
	ahptypes.ActionTypeSessionActiveClientSet:              true,
	ahptypes.ActionTypeSessionActiveClientRemoved:          true,
	ahptypes.ActionTypeSessionWorkingDirectorySet:          true,
	ahptypes.ActionTypeSessionWorkingDirectoryRemoved:      true,
	ahptypes.ActionTypeSessionWorkingDirectoryReplaced:     true,
	ahptypes.ActionTypeSessionCustomizationToggled:         true,
	ahptypes.ActionTypeSessionMcpServerStartRequested:      true,
	ahptypes.ActionTypeSessionMcpServerStopRequested:       true,
	ahptypes.ActionTypeSessionMcpServerBackgroundRequested: true,
	ahptypes.ActionTypeSessionIsReadChanged:                true,
	ahptypes.ActionTypeSessionIsArchivedChanged:            true,
	ahptypes.ActionTypeSessionConfigChanged:                true,
	ahptypes.ActionTypeChatTurnStarted:                     true,
	ahptypes.ActionTypeChatToolCallConfirmed:               true,
	ahptypes.ActionTypeChatToolCallComplete:                true,
	ahptypes.ActionTypeChatToolCallResultConfirmed:         true,
	ahptypes.ActionTypeChatToolCallContentChanged:          true,
	ahptypes.ActionTypeChatTurnCancelled:                   true,
	ahptypes.ActionTypeChatTurnResume:                      true,
	ahptypes.ActionTypeChatWorkingDirectorySet:             true,
	ahptypes.ActionTypeChatWorkingDirectoryRemoved:         true,
	ahptypes.ActionTypeChatPendingMessageSet:               true,
	ahptypes.ActionTypeChatPendingMessageRemoved:           true,
	ahptypes.ActionTypeChatQueuedMessagesReordered:         true,
	ahptypes.ActionTypeChatDraftChanged:                    true,
	ahptypes.ActionTypeChatIsReadChanged:                   true,
	ahptypes.ActionTypeChatIsArchivedChanged:               true,
	ahptypes.ActionTypeChatConfigChanged:                   true,
	ahptypes.ActionTypeChatInputAnswerChanged:              true,
	ahptypes.ActionTypeChatInputCompleted:                  true,
	ahptypes.ActionTypeChatTruncated:                       true,
	ahptypes.ActionTypeChangesetFilesReviewChanged:         true,
	ahptypes.ActionTypeAnnotationsSet:                      true,
	ahptypes.ActionTypeAnnotationsUpdated:                  true,
	ahptypes.ActionTypeAnnotationsRemoved:                  true,
	ahptypes.ActionTypeAnnotationsEntrySet:                 true,
	ahptypes.ActionTypeAnnotationsEntryRemoved:             true,
	ahptypes.ActionTypeTerminalInput:                       true,
	ahptypes.ActionTypeTerminalResized:                     true,
	ahptypes.ActionTypeTerminalClaimed:                     true,
	ahptypes.ActionTypeTerminalTitleChanged:                true,
	ahptypes.ActionTypeTerminalCleared:                     true,
	ahptypes.ActionTypeAutomationCreateRequested:           true,
	ahptypes.ActionTypeAutomationUpdateRequested:           true,
	ahptypes.ActionTypeAutomationRemoved:                   true,
	ahptypes.ActionTypeAutomationRunCancelRequested:        true,
}

// IsClientDispatchable reports whether clients may dispatch actions of type t.
func IsClientDispatchable(t ahptypes.ActionType) bool { return clientDispatchable[t] }

// typeByGo maps each concrete action struct type to its wire type string.
var typeByGo = func() map[reflect.Type]ahptypes.ActionType {
	m := make(map[reflect.Type]ahptypes.ActionType, len(allActionTypes))
	for _, t := range allActionTypes {
		var a ahptypes.StateAction
		if err := json.Unmarshal([]byte(`{"type":"`+string(t)+`"}`), &a); err != nil || a.Value == nil {
			panic(fmt.Sprintf("reducer: cannot decode action type %s: %v", t, err))
		}
		if _, unknown := a.Value.(*ahptypes.StateActionUnknown); unknown {
			panic(fmt.Sprintf("reducer: ahptypes does not know action type %s", t))
		}
		m[reflect.TypeOf(a.Value)] = t
	}
	return m
}()

// TypeOf returns the wire type of a. For an action the host does not know it
// returns the raw "type" member. It returns "" when a is empty.
func TypeOf(a ahptypes.StateAction) ahptypes.ActionType {
	if a.Value == nil {
		return ""
	}
	if u, ok := a.Value.(*ahptypes.StateActionUnknown); ok {
		var probe struct {
			Type ahptypes.ActionType `json:"type"`
		}
		_ = json.Unmarshal(u.Raw, &probe)
		return probe.Type
	}
	return typeByGo[reflect.TypeOf(a.Value)]
}

// FillType sets the Type field of a's concrete action struct when it is
// empty, so callers can build actions without repeating the type string. It
// fails when a holds no action, an unknown action, or a Type that does not
// match the struct.
func FillType(a ahptypes.StateAction) error {
	if a.Value == nil {
		return fmt.Errorf("action is empty")
	}
	if _, ok := a.Value.(*ahptypes.StateActionUnknown); ok {
		return fmt.Errorf("action type %q is not known to this host", TypeOf(a))
	}
	want, ok := typeByGo[reflect.TypeOf(a.Value)]
	if !ok {
		return fmt.Errorf("unsupported action value %T", a.Value)
	}
	v := reflect.ValueOf(a.Value)
	if v.IsNil() {
		return fmt.Errorf("action value %T is nil", a.Value)
	}
	f := v.Elem().FieldByName("Type")
	if !f.IsValid() || f.Type() != reflect.TypeOf(ahptypes.ActionType("")) {
		return fmt.Errorf("action value %T has no Type field", a.Value)
	}
	switch got := ahptypes.ActionType(f.String()); got {
	case "":
		f.SetString(string(want))
	case want:
	default:
		return fmt.Errorf("action value %T has type %q, want %q", a.Value, got, want)
	}
	return nil
}

// ScopeOf returns the channel kind whose reducer handles actions of type t.
func ScopeOf(t ahptypes.ActionType) Kind {
	s := string(t)
	switch {
	case strings.HasPrefix(s, "root/"):
		return KindRoot
	case strings.HasPrefix(s, "session/"):
		return KindSession
	case strings.HasPrefix(s, "chat/"):
		return KindChat
	}
	return KindUnknown
}
