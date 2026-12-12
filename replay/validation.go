package replay

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/arloliu/helix/types"
)

// maxReplayBatchStatements is the most statements a replayed batch may carry.
// It is the drivers' own batch limit, and the envelope decoder refuses a message that declares more.
const maxReplayBatchStatements = 65535

const (
	memoryReplayerComponent = "replay.MemoryReplayer"
	natsReplayerComponent   = "replay.NATSReplayer"
	memoryWorkerComponent   = "replay.MemoryWorker"
	natsWorkerComponent     = "replay.NATSWorker"
)

var natsTokenPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func newOptionError(component, option, reason string) error {
	return &types.OptionError{Component: component, Option: option, Reason: reason}
}

func joinValidationErrors(errs ...error) error {
	nonNil := make([]error, 0, len(errs))
	for _, err := range errs {
		if err != nil {
			nonNil = append(nonNil, err)
		}
	}
	if len(nonNil) == 0 {
		return nil
	}

	return errors.Join(nonNil...)
}

func optionErrPositiveInt(component, option string) error {
	return newOptionError(component, option, "must be > 0")
}

func optionErrNonNegativeInt(component, option string) error {
	return newOptionError(component, option, "must be >= 0")
}

func optionErrPositiveDuration(component, option string) error {
	return newOptionError(component, option, "must be > 0")
}

func optionErrClusterNames(component, option string, err error) error {
	return newOptionError(component, option, strings.TrimSpace(fmt.Sprintf("%v", err)))
}

func validateWorkerConfigForChecked(config WorkerConfig, component string) error {
	errList := make([]error, 0, 9)

	if config.BatchSize <= 0 {
		errList = append(errList, optionErrPositiveInt(component, "WithBatchSize"))
	}
	if config.PollInterval <= 0 {
		errList = append(errList, optionErrPositiveDuration(component, "WithPollInterval"))
	}
	if config.RetryDelay <= 0 {
		errList = append(errList, optionErrPositiveDuration(component, "WithRetryDelay"))
	}
	if config.MaxRetryDelay <= 0 {
		errList = append(errList, optionErrPositiveDuration(component, "WithMaxRetryDelay"))
	}
	if config.RetryDelay > 0 && config.MaxRetryDelay > 0 && config.MaxRetryDelay < config.RetryDelay {
		errList = append(errList,
			newOptionError(component, "WithMaxRetryDelay",
				"must be >= retry delay configured by WithRetryDelay"),
		)
	}
	if config.ExecuteTimeout <= 0 {
		errList = append(errList, optionErrPositiveDuration(component, "WithExecuteTimeout"))
	}
	if config.MaxAttempts <= 0 {
		errList = append(errList, optionErrPositiveInt(component, "WithMaxAttempts"))
	}
	if config.RetryWindow <= 0 {
		errList = append(errList, optionErrPositiveDuration(component, "WithRetryWindow"))
	}
	if !config.RetryPolicy.valid() {
		errList = append(errList, newOptionError(component, "WithRetryPolicy",
			"must be RetryBounded or RetryWhileRetained"))
	}
	if config.HighPriorityRatio < 0 {
		errList = append(errList, optionErrNonNegativeInt(component, "WithHighPriorityRatio"))
	}
	if err := config.ClusterNames.Validate(); err != nil {
		errList = append(errList, optionErrClusterNames(component, "WithWorkerClusterNames", err))
	}

	return joinValidationErrors(errList...)
}

func validateWorkerInputsForChecked(component string, hasReplayer bool, execute ExecuteFunc) error {
	errList := make([]error, 0, 2)

	if !hasReplayer {
		errList = append(errList, newOptionError(component, "replayer", "must be non-nil"))
	}
	if execute == nil {
		errList = append(errList, newOptionError(component, "execute", "must be non-nil"))
	}

	return joinValidationErrors(errList...)
}

func validateNATSReplayerConfigForChecked(config NATSReplayerConfig) error {
	errList := make([]error, 0, 7)

	if err := validateNATSStreamName(config.StreamName); err != nil {
		errList = append(errList,
			newOptionError(natsReplayerComponent, "WithStreamName", err.Error()),
		)
	}
	if err := validateNATSSubjectPrefix(config.SubjectPrefix); err != nil {
		errList = append(errList,
			newOptionError(natsReplayerComponent, "WithSubjectPrefix", err.Error()),
		)
	}
	if config.Replicas <= 0 {
		errList = append(errList, optionErrPositiveInt(natsReplayerComponent, "WithReplicas"))
	}
	if config.PublishTimeout <= 0 {
		errList = append(errList, optionErrPositiveDuration(natsReplayerComponent, "WithPublishTimeout"))
	}
	if config.MaxAckPending <= 0 {
		errList = append(errList, optionErrPositiveInt(natsReplayerComponent, "WithMaxAckPending"))
	}
	if config.MaxRequestBatch <= 0 {
		errList = append(errList, optionErrPositiveInt(natsReplayerComponent, "WithMaxRequestBatch"))
	}
	if config.AckWait <= 0 {
		errList = append(errList, optionErrPositiveDuration(natsReplayerComponent, "WithAckWait"))
	}
	// MaxDeliver is deliberately absent: it is the delivery budget only under
	// RetryBounded, which the replayer does not know about.
	// validateNATSRetryBudget checks it where the policy is known.
	if !isValidDiscardPolicy(config.DiscardPolicy) {
		errList = append(errList,
			newOptionError(natsReplayerComponent, "WithDiscardPolicy", "must be DiscardOld or DiscardNew"),
		)
	}
	if config.BindExistingStream {
		errList = append(errList, validateNATSBindOptions(config)...)
	}

	return joinValidationErrors(errList...)
}

// validateNATSBindOptions reports each stream setting a bound configuration moved off its default.
// Those settings belong to the stream an administrator created, so the replayer could only ignore them.
func validateNATSBindOptions(config NATSReplayerConfig) []error {
	defaults := DefaultNATSReplayerConfig()
	const reason = "must keep its default with WithBindExistingStream, which uses the stream's own value"
	var errList []error
	add := func(changed bool, option, note string) {
		if changed {
			errList = append(errList, newOptionError(natsReplayerComponent, option, reason+note))
		}
	}
	add(config.MaxAge != defaults.MaxAge, "WithMaxAge", "")
	add(config.MaxMsgs != defaults.MaxMsgs, "WithMaxMsgs", "")
	add(config.MaxBytes != defaults.MaxBytes, "WithMaxBytes", "")
	add(config.Replicas != defaults.Replicas, "WithReplicas", "")
	add(config.DiscardPolicy != defaults.DiscardPolicy, "WithDiscardPolicy", " (WithRejectNewOnLimit sets it too)")
	add(config.DuplicateWindow != defaults.DuplicateWindow, "WithDuplicateWindow", "")

	return errList
}

// validateNATSRetryBudget reports the option error a NATS worker's delivery
// budget produces.
// Under [RetryBounded] the consumer's MaxDeliver is that budget, so it must be positive.
// Under [RetryWhileRetained] the replayer writes -1 (unlimited) to its consumers instead once the worker is built,
// so any value is accepted.
func validateNATSRetryBudget(policy ReplayRetryPolicy, replayer *NATSReplayer) error {
	if policy != RetryBounded || replayer == nil || replayer.config.MaxDeliver > 0 {
		return nil
	}

	return optionErrPositiveInt(natsReplayerComponent, "WithMaxDeliver")
}

// validateNATSBatchSize reports the option error for a worker batch size the replayer would cap:
// one above its pull request limit, which the server would refuse on every fetch.
// It reads only the replayer's local configuration, as [validateNATSRetryBudget] does.
func validateNATSBatchSize(batchSize int, replayer *NATSReplayer) error {
	if replayer == nil || replayer.cappedBatch(batchSize) == batchSize {
		return nil
	}

	return newOptionError(natsWorkerComponent, "WithBatchSize",
		fmt.Sprintf("must be <= %d, the replayer's WithMaxRequestBatch", replayer.config.MaxRequestBatch))
}

// validateNATSReplayerBuilt reports the option error for a replayer NewNATSReplayer did not build,
// which a worker would otherwise find only on its own goroutine.
// A nil replayer has its own error and is not reported here.
func validateNATSReplayerBuilt(replayer *NATSReplayer) error {
	if replayer == nil || replayer.stream != nil {
		return nil
	}

	return newOptionError(natsWorkerComponent, "replayer", "must be built by NewNATSReplayer")
}

// validateBoundStreamConfig reports every condition cfg fails for a stream a replayer binds to,
// each naming the setting and the value found.
// It judges the configuration alone, so it sends no request.
func validateBoundStreamConfig(cfg jetstream.StreamConfig, prefix string) error {
	var errList []error
	if cfg.Retention != jetstream.WorkQueuePolicy {
		errList = append(errList, fmt.Errorf("retention is %s, must be WorkQueue", cfg.Retention))
	}

	subjects := make([]string, 0, 4)
	for _, priority := range []string{"high", "low"} {
		for _, cluster := range []types.ClusterID{types.ClusterA, types.ClusterB} {
			subjects = append(subjects, prefix+"."+priority+"."+string(cluster))
		}
	}
	var uncovered []string
	for _, subject := range subjects {
		if !slices.ContainsFunc(cfg.Subjects, func(pattern string) bool { return subjectMatches(subject, pattern) }) {
			uncovered = append(uncovered, subject)
		}
	}
	if len(uncovered) > 0 {
		errList = append(errList, fmt.Errorf("subjects %q do not cover %s", cfg.Subjects, strings.Join(uncovered, ", ")))
	}
	// An empty source transforms every subject the stream takes.
	if t := cfg.SubjectTransform; t != nil &&
		(t.Source == "" || slices.ContainsFunc(subjects, func(subject string) bool { return subjectMatches(subject, t.Source) })) {
		errList = append(errList, fmt.Errorf("subject transform source %q rewrites the replay subjects", t.Source))
	}

	if cfg.Sealed {
		errList = append(errList, errors.New("sealed is true, must be false"))
	}
	if cfg.Mirror != nil {
		errList = append(errList, fmt.Errorf("mirror is set, of stream %q, must be unset", cfg.Mirror.Name))
	}
	if cfg.NoAck {
		errList = append(errList, errors.New("no-ack is true, must be false"))
	}
	if cfg.ConsumerLimits.InactiveThreshold != 0 {
		errList = append(errList, fmt.Errorf("consumer limits inactive threshold is %s, must be unset",
			cfg.ConsumerLimits.InactiveThreshold))
	}
	if cfg.SubjectDeleteMarkerTTL != 0 {
		errList = append(errList, fmt.Errorf("subject delete marker TTL is %s, must be unset", cfg.SubjectDeleteMarkerTTL))
	}

	return joinValidationErrors(errList...)
}

// subjectMatches reports whether the literal subject matches pattern,
// in which "*" stands for one token and ">" for the one or more tokens that remain.
func subjectMatches(subject, pattern string) bool {
	tokens := strings.Split(subject, ".")
	patternTokens := strings.Split(pattern, ".")
	for i, p := range patternTokens {
		if p == ">" {
			return i < len(tokens)
		}
		if i >= len(tokens) || (p != "*" && p != tokens[i]) {
			return false
		}
	}

	return len(tokens) == len(patternTokens)
}

func isValidDiscardPolicy(policy jetstream.DiscardPolicy) bool {
	return policy == jetstream.DiscardOld || policy == jetstream.DiscardNew
}

func validateNATSStreamName(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return errors.New("must be non-empty")
	}
	if trimmed != name {
		return errors.New("must not have leading or trailing whitespace")
	}
	if !natsTokenPattern.MatchString(trimmed) {
		return errors.New("must contain only letters, numbers, underscores, or hyphens")
	}

	return nil
}

func validateNATSSubjectPrefix(prefix string) error {
	trimmed := strings.TrimSpace(prefix)
	if trimmed == "" {
		return errors.New("must be non-empty")
	}
	if trimmed != prefix {
		return errors.New("must not have leading or trailing whitespace")
	}
	tokens := strings.SplitSeq(trimmed, ".")
	for token := range tokens {
		if token == "" {
			return errors.New("must not contain empty subject tokens")
		}
		if !natsTokenPattern.MatchString(token) {
			return errors.New("tokens must contain only letters, numbers, underscores, or hyphens")
		}
	}

	return nil
}

// validatePayload rejects a payload whose target cluster is unknown,
// a batch with more statements than a replay message may carry,
// or a payload whose arguments the replay wire format cannot carry.
// Encodability has exactly one definition, the encoder itself: the memory
// backend runs it as a dry run.
// Both replayers give the same answer for a batch.
// For a payload that is not a batch they differ:
// this checks the arguments of its statements too,
// while the NATS replayer neither encodes nor publishes those statements.
func validatePayload(payload types.ReplayPayload) error {
	if err := validateTargetCluster(payload.TargetCluster); err != nil {
		return err
	}
	if err := validateBatchStatementCount(payload); err != nil {
		return err
	}
	if _, err := encodeArgs(payload.Args); err != nil {
		return err
	}
	for _, stmt := range payload.BatchStatements {
		if _, err := encodeArgs(stmt.Args); err != nil {
			return err
		}
	}

	return nil
}

// validateBatchStatementCount rejects a batch with more statements than a replay message may carry,
// so a publisher never stores a message its own workers refuse to decode.
// It runs before any argument is encoded.
func validateBatchStatementCount(payload types.ReplayPayload) error {
	if !payload.IsBatch || len(payload.BatchStatements) <= maxReplayBatchStatements {
		return nil
	}

	return fmt.Errorf("%w: %d, the maximum is %d",
		types.ErrReplayBatchTooLarge, len(payload.BatchStatements), maxReplayBatchStatements)
}

// validateTargetCluster rejects a replay payload whose TargetCluster is
// neither ClusterA nor ClusterB.
// Such a payload cannot be routed by any client,
// so it is refused before it can occupy queue capacity.
func validateTargetCluster(cluster types.ClusterID) error {
	if cluster == types.ClusterA || cluster == types.ClusterB {
		return nil
	}

	return fmt.Errorf("%w: replay target %q", types.ErrInvalidCluster, cluster)
}
