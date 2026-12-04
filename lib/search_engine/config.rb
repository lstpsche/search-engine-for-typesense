# frozen_string_literal: true

require 'set'
require 'search_engine/config/typesense'
require 'search_engine/config/selection'
require 'search_engine/config/observability'
require 'search_engine/config/presets'
require 'search_engine/config/validators'

module SearchEngine
  # Central configuration container for the engine.
  #
  # Holds connection details, timeouts, retry policy, default search knobs,
  # and caching switches. Mutable by design and safe to reuse across threads
  # via the module-level {SearchEngine.configure} method.
  #
  # All attributes have sensible defaults for development. Values may be
  # hydrated from ENV via {#hydrate_from_env!}. Validation is lightweight and
  # intentionally does not require secrets at boot.
  class Config
    # @!attribute [rw] api_key
    #   @return [String, nil] secret Typesense API key (redacted in logs)
    # @!attribute [rw] host
    #   @return [String] hostname of the Typesense server
    # @!attribute [rw] port
    #   @return [Integer] TCP port for the Typesense server
    # @!attribute [rw] protocol
    #   @return [String] one of "http" or "https"
    # @!attribute [rw] timeout_ms
    #   @return [Integer] request total timeout in milliseconds
    # @!attribute [rw] open_timeout_ms
    #   @return [Integer] connect/open timeout in milliseconds
    # @!attribute [rw] retries
    #   @return [Hash] retry policy with keys { attempts: Integer, backoff: Float or Range<Float> }
    # @!attribute [rw] logger
    #   @return [#info,#warn,#error] logger to use; defaults to Rails.logger
    # @!attribute [rw] default_query_by
    #   @return [String, nil] comma-separated list of fields used to query by
    # @!attribute [rw] default_infix
    #   @return [String] Typesense infix option (e.g., "fallback")
    # @!attribute [rw] use_cache
    #   @return [Boolean] whether to allow URL-level caching
    # @!attribute [rw] cache_ttl_s
    #   @return [Integer] cache TTL in seconds (URL-level only)
    # @!attribute [rw] strict_fields
    #   @return [Boolean] when true, the Parser validates field names/types and raises
    #     friendly errors; when false, unknown fields are allowed (operators and shapes
    #     are still validated). Defaults to true in development/test.
    # @!attribute [rw] multi_search_limit
    #   @return [Integer] maximum number of searches allowed in a single multi-search call (default: 50)
    # @!attribute [rw] test_mode
    #   @return [Boolean] when true, avoid network I/O via an offline client
    # @!attribute [rw] default_console_model
    #   @return [Class, String, nil] default model used by console helpers (SE.q/SE.rel)
    # @!attribute [rw] search_engine_models
    #   @return [String, nil, false] path to host app SearchEngine models directory. May be
    #     relative to `Rails.root` (e.g., "app/search_engine") or absolute. When `nil` or
    #     `false`, gem-managed loading of host SearchEngine models is disabled.
    # @!attribute [rw] syncable_callback_timing
    #   @return [Symbol] controls ActiveRecordSyncable callback timing.
    #     +:after_commit+ (default) uses +after_*_commit+ callbacks (safe, post-transaction).
    #     +:after_save+ uses legacy +after_*+ callbacks (in-transaction).
    attr_accessor :logger,
                  :default_query_by,
                  :default_infix,
                  :use_cache,
                  :cache_ttl_s,
                  :strict_fields,
                  :test_mode,
                  :multi_search_limit,
                  :client,
                  :default_console_model,
                  :search_engine_models,
                  :relation_print_materializes,
                  :syncable_callback_timing

    # Lightweight nested configuration for schema lifecycle.
    class SchemaConfig
      # @return [#call, nil] optional around hook for alias-changing rebuilds and rollbacks
      attr_accessor :around_rebuild

      # Retention knobs for physical collections
      class RetentionConfig
        # @return [Integer] how many previous physical collections to keep after swap (default: 0)
        attr_accessor :keep_last

        def initialize
          @keep_last = 0
        end
      end

      # @return [SearchEngine::Config::SchemaConfig::RetentionConfig]
      attr_reader :retention

      def initialize
        @retention = RetentionConfig.new
        @around_rebuild = nil
      end
    end

    # Lightweight nested configuration for indexer/import settings.
    class IndexerConfig
      # @return [Integer] default batch size when not provided explicitly
      attr_accessor :batch_size
      # @return [Integer, nil] optional override for import read timeout (ms)
      attr_accessor :timeout_ms
      # @return [Hash] retry policy: { attempts: Integer, base: Float, max: Float, jitter_fraction: Float }
      attr_accessor :retries
      # @return [Boolean] whether to gzip JSONL payloads (disabled by default)
      attr_accessor :gzip
      # @return [Symbol] dispatcher mode: :active_job or :inline
      attr_accessor :dispatch
      # @return [String] queue name for ActiveJob enqueues
      attr_accessor :queue_name
      # @return [Symbol] partition execution mode: :inline or :active_job
      attr_accessor :partition_execution
      # @return [String, nil] optional queue override for async partition jobs
      attr_accessor :partition_queue_name
      # @return [Integer] parent wait polling interval for async partition runs (seconds)
      attr_accessor :partition_poll_interval_s
      # @return [Integer, nil] maximum parent wait budget for async partition runs (seconds)
      attr_accessor :partition_timeout_s
      # @return [Integer] TTL for async partition run metadata (seconds)
      attr_accessor :partition_run_ttl_s
      # @return [Object, nil] custom async partition run store
      attr_accessor :partition_run_store
      # @return [Boolean] whether to run model.count for progress bar estimates (default true)
      attr_accessor :estimate_progress
      # @return [Integer, nil] graceful-shutdown timeout (seconds) for the parallel
      #   partition pool. When nil, falls back to InterruptiblePool::GRACEFUL_TIMEOUT (3600s).
      attr_accessor :pool_timeout

      def initialize
        @batch_size = 2000
        @timeout_ms = nil
        @retries = { attempts: 3, base: 0.5, max: 5.0, jitter_fraction: 0.2 }
        @gzip = false
        @dispatch = active_job_available? ? :active_job : :inline
        @queue_name = 'search_index'
        @partition_execution = :inline
        @partition_queue_name = nil
        @partition_poll_interval_s = 2
        @partition_timeout_s = nil
        @partition_run_ttl_s = 86_400
        @partition_run_store = nil
        @estimate_progress = true
        @pool_timeout = nil
      end

      private

      def active_job_available?
        defined?(::ActiveJob::Base)
      end
    end

    # Lightweight nested configuration for data source adapters.
    class SourcesConfig
      # Defaults for ActiveRecord-backed source adapter.
      class ActiveRecordConfig
        # @return [Integer] default batch size for ORM batching
        attr_accessor :batch_size
        # @return [Boolean] mark relations as readonly to avoid dirty tracking
        attr_accessor :readonly
        # @return [Boolean] wrap fetching into a read-only transaction (best-effort, off by default)
        attr_accessor :use_transaction

        def initialize
          @batch_size = 2000
          @readonly = true
          @use_transaction = false
        end
      end

      # Defaults for raw SQL streaming source adapter.
      class SQLConfig
        # @return [Integer] default fetch size for server-side cursor/streaming
        attr_accessor :fetch_size
        # @return [Integer, nil] optional per-statement timeout (ms)
        attr_accessor :statement_timeout_ms
        # @return [Symbol] preferred row shape (:auto, :hash)
        attr_accessor :row_shape

        def initialize
          @fetch_size = 2000
          @statement_timeout_ms = nil
          @row_shape = :auto
        end
      end

      # Defaults for lambda-backed source adapter.
      class LambdaConfig
        # @return [Integer, nil] optional hint used for validation/metrics only
        attr_accessor :max_batch_size_hint

        def initialize
          @max_batch_size_hint = nil
        end
      end

      # @return [SearchEngine::Config::SourcesConfig::ActiveRecordConfig]
      def active_record
        @active_record ||= ActiveRecordConfig.new
      end

      # @return [SearchEngine::Config::SourcesConfig::SQLConfig]
      def sql
        @sql ||= SQLConfig.new
      end

      # @return [SearchEngine::Config::SourcesConfig::LambdaConfig]
      def lambda
        @lambda ||= LambdaConfig.new
      end
    end

    # Lightweight nested configuration for mapper.
    class MapperConfig
      # @return [Boolean] when true, unknown keys raise; when false, they are reported as warnings
      attr_accessor :strict_unknown_keys
      # @return [Hash] nested coercions config: { enabled: Boolean, rules: Hash }
      attr_accessor :coercions
      # @return [Integer] maximum number of error samples to include in reports
      attr_accessor :max_error_samples

      def initialize
        @strict_unknown_keys = false
        @coercions = { enabled: false, rules: {} }
        @max_error_samples = 5
      end
    end

    # Lightweight nested configuration for partitioning.
    class PartitioningConfig
      # @return [Proc, nil] optional resolver for default physical collection
      attr_accessor :default_into_resolver
      # @return [Integer, nil] timeout in ms for before hook
      attr_accessor :before_hook_timeout_ms
      # @return [Integer, nil] timeout in ms for after hook
      attr_accessor :after_hook_timeout_ms
      # @return [Integer] maximum error samples to include in payloads
      attr_accessor :max_error_samples

      def initialize
        @default_into_resolver = nil
        @before_hook_timeout_ms = nil
        @after_hook_timeout_ms = nil
        @max_error_samples = 5
      end
    end

    # Lightweight nested configuration for stale deletes.
    class StaleDeletesConfig
      # @return [Boolean] global kill switch
      attr_accessor :enabled
      # @return [Boolean] strict mode blocks suspicious filters
      attr_accessor :strict_mode
      # @return [Integer, nil] timeout in ms for delete requests
      attr_accessor :timeout_ms
      # @return [Boolean] enable found estimation via search
      attr_accessor :estimation_enabled

      def initialize
        @enabled = true
        @strict_mode = false
        @timeout_ms = nil
        @estimation_enabled = false
      end
    end

    # Lightweight nested configuration for PostgreSQL outbox sync.
    class PostgresOutboxConfig
      # @return [Boolean] global kill switch for PostgreSQL outbox sync
      attr_accessor :enabled
      # @return [String] database table used by host-managed outbox events
      attr_accessor :table_name
      # @return [String] database table used by host-managed outbox deliveries
      attr_accessor :delivery_table_name
      # @return [String] database table used by host-managed drain slots
      attr_accessor :drain_slot_table_name
      # @return [String, nil] optional checkpoint table for bounded delivery discovery
      attr_accessor :materialization_cursor_table_name
      # @return [String] PostgreSQL notification channel for wakeups
      attr_accessor :channel
      # @return [String] queue name used by host app job dispatch
      attr_accessor :queue_name
      # @return [Integer] maximum events to claim per processing batch
      attr_accessor :batch_size
      # @return [Hash] optional per-collection processing batch sizes
      attr_accessor :batch_sizes
      # @return [Integer] maximum processing attempts before leaving an event failed
      attr_accessor :max_attempts
      # @return [Integer] notification enqueue, reconnect backoff base, and advisory-lock retry interval in seconds
      attr_accessor :poll_interval_s
      # @return [Integer] idle listener timeout before fallback enqueue, in seconds
      attr_accessor :listener_wait_timeout_s
      # @return [Integer] processing timeout in seconds
      attr_accessor :processing_timeout_s
      # @return [Integer] retention period in seconds
      attr_accessor :retention_s
      # @return [Boolean] whether host processing should use advisory locking
      attr_accessor :advisory_lock
      # @return [Integer, nil] optional PostgreSQL advisory lock key
      attr_accessor :advisory_lock_key
      # @return [#call] predicate controlling whether listener work may run
      attr_accessor :listener_enabled
      # @return [Hash] host-provided collection processors by collection name
      attr_accessor :collection_processors
      # @return [#call] retry backoff calculator receiving the attempt number
      attr_accessor :retry_backoff
      # @return [#call] resolver returning configured delivery targets
      attr_accessor :delivery_targets
      # @return [Integer] default maximum concurrent drain jobs per delivery target
      attr_accessor :drain_target_parallelism
      # @return [Integer] maximum drain batches a slot-aware job may run before yielding
      attr_accessor :drain_job_max_batches
      # @return [Integer, nil] optional runtime budget in seconds for slot-aware drain jobs
      attr_accessor :drain_job_max_runtime_s
      # @return [Boolean] clear Typesense's server-side search cache before acknowledging a processed group
      attr_accessor :clear_cache_after_write

      def initialize
        @enabled = false
        @table_name = 'search_engine_outbox_events'
        @delivery_table_name = 'search_engine_outbox_deliveries'
        @drain_slot_table_name = 'search_engine_outbox_drain_slots'
        @channel = 'search_engine_outbox'
        @queue_name = 'search_engine'
        @batch_size = 1000
        @batch_sizes = {}
        @max_attempts = 10
        @poll_interval_s = 5
        @listener_wait_timeout_s = 30
        @processing_timeout_s = 900
        @retention_s = 604_800
        @advisory_lock = false
        @advisory_lock_key = nil
        @listener_enabled = -> { false }
        @collection_processors = {}
        @retry_backoff = ->(attempt) { [attempt.to_i, 1].max * 5 }
        @delivery_targets = -> { [] }
        @drain_target_parallelism = 1
        @drain_job_max_batches = 1
        @drain_job_max_runtime_s = nil
        @clear_cache_after_write = false
      end

      # Resolve the processing batch size for a collection.
      #
      # @param collection [String, Symbol, nil] collection name
      # @return [Integer] positive per-collection batch size or global fallback
      def batch_size_for(collection)
        configured = normalized_batch_sizes[collection.to_s]
        return configured if configured&.positive?

        batch_size.to_i
      end

      # Whether any positive per-collection batch sizes are configured.
      #
      # @return [Boolean]
      def collection_batch_sizes?
        normalized_batch_sizes.any?
      end

      # Normalized positive per-collection batch sizes keyed by collection name.
      #
      # @return [Hash<String, Integer>]
      def normalized_batch_sizes
        Hash(batch_sizes).each_with_object({}) do |(key, value), result|
          size = value.to_i
          result[key.to_s] = size if size.positive?
        end
      end
    end

    # Lightweight nested configuration for observability/logging.
    # Kept for backward compatibility during refactor; delegates to external class.
    #
    # Defaults are quiet by design:
    # - enabled: false (no legacy compact logger unless explicitly turned on)
    # Enable by setting `config.observability.enabled = true` in the initializer.
    class ObservabilityConfig < Observability
      # @return [Boolean] enable the compact logging subscriber automatically
      attr_accessor :enabled
      # @return [Symbol] :kv or :json
      attr_accessor :log_format
      # @return [Integer] maximum message length for error samples in logs
      attr_accessor :max_message_length
      # @return [Boolean] include short error messages in logs for batch/stale events
      attr_accessor :include_error_messages
      # @return [Boolean] also emit legacy event aliases where applicable
      attr_accessor :emit_legacy_event_aliases
      # @return [Boolean] when true (default), float arrays inside +vector_query+
      #   strings are replaced with +[<N dims>]+ in logs and telemetry payloads.
      #   Set to +false+ to see raw vectors for debugging.
      attr_accessor :redact_vectors

      def initialize
        super()

        @enabled = false
        @log_format = :kv
        @max_message_length = 200
        @include_error_messages = false
        @emit_legacy_event_aliases = true
        @redact_vectors = true
      end
    end

    # Lightweight nested configuration for grouping UX.
    class GroupingConfig
      # @return [Boolean] emit non-fatal warnings for ambiguous combinations
      attr_accessor :warn_on_ambiguous

      def initialize
        @warn_on_ambiguous = true
      end
    end

    # Lightweight nested configuration for selection/hydration.
    # Controls strictness of missing attributes during hydration.
    class SelectionConfig < Selection
      # @return [Boolean] when true, missing requested fields raise MissingField
      attr_accessor :strict_missing

      def initialize
        super()

        @strict_missing = false
      end
    end

    # Lightweight nested configuration for default presets resolution.
    # Controls namespacing and enablement.
    class PresetsConfig < Presets
      class << self
        # Delegate to Presets class methods to preserve existing call sites
        def normalize_enabled(value)
          Presets.normalize_enabled(value)
        end

        def normalize_namespace(value)
          Presets.normalize_namespace(value)
        end
      end
    end

    # Lightweight nested configuration for curation DSL.
    # Controls validation rules and list limits.
    class CurationConfig
      # @return [Integer] maximum number of pinned IDs allowed (default: 50)
      # @see https://nikita-shkoda.mintlify.app/projects/search-engine-for-typesense/v30.1/curation
      attr_accessor :max_pins
      # @return [Integer] maximum number of hidden IDs allowed (default: 200)
      # @see https://nikita-shkoda.mintlify.app/projects/search-engine-for-typesense/v30.1/curation
      attr_accessor :max_hidden
      # @return [Regexp] allowed curated ID pattern (used for IDs and override tags)
      # @see https://nikita-shkoda.mintlify.app/projects/search-engine-for-typesense/v30.1/curation
      attr_accessor :id_regex

      def initialize
        @max_pins = 50
        @max_hidden = 200
        @id_regex = /\A[\w\-:.]+\z/
      end
    end

    # Lightweight nested configuration for global embedding defaults.
    # Provides a default model, optional API key, and extra model_config
    # used by the Schema DSL when compiling auto-embedding fields.
    class EmbeddingConfig
      # @return [String, nil] default embedding model name (e.g. "ts/all-MiniLM-L12-v2")
      attr_accessor :model
      # @return [String, nil] API key for remote embedding providers (e.g. OpenAI)
      attr_accessor :api_key
      # @return [Hash, nil] extra model_config passed to Typesense embed block
      attr_accessor :model_config
      # @return [Float] tolerance for vector search weights sum validation.
      #   Weights must sum to ~1.0 within this tolerance. With many small weights
      #   floating-point drift can exceed the default. Adjust via
      #   +config.embedding.weights_sum_tolerance = 0.05+.
      attr_accessor :weights_sum_tolerance

      def initialize
        @model = nil
        @api_key = nil
        @model_config = nil
        @weights_sum_tolerance = 0.01
      end
    end

    # Create a new configuration with defaults, optionally hydrated from ENV.
    #
    # @param env [#[]] environment-like object (defaults to ::ENV)
    def initialize(env = ENV)
      @warned_incomplete = false
      set_defaults!(env)
      hydrate_from_env!(env, override_existing: true)
    end

    # Populate sane defaults for development.
    # @return [void]
    def set_defaults!(env = ENV)
      # typesense transport defaults
      typesense.api_key = nil
      typesense.host = 'localhost'
      typesense.port = 8108
      typesense.protocol = 'http'
      typesense.timeout_ms = 3_600_000
      typesense.open_timeout_ms = 1_000
      typesense.retries = { attempts: 2, backoff: (10.0..60.0) }
      @default_query_by = nil
      @default_infix = 'fallback'
      @use_cache = true
      @cache_ttl_s = 60
      @strict_fields = default_strict_fields
      @test_mode = default_test_mode(env)
      @logger = default_logger
      @multi_search_limit = 50
      @schema = SchemaConfig.new
      @indexer = IndexerConfig.new
      @sources = SourcesConfig.new
      @mapper = MapperConfig.new
      @partitioning = PartitioningConfig.new
      @stale_deletes = StaleDeletesConfig.new
      @postgres_outbox = PostgresOutboxConfig.new
      @observability = ObservabilityConfig.new
      @grouping = GroupingConfig.new
      @selection = SelectionConfig.new
      @presets = PresetsConfig.new
      @curation = CurationConfig.new
      @embedding = EmbeddingConfig.new
      @default_console_model = nil
      # Path may be relative to Rails.root or absolute. Set nil/false to disable.
      @search_engine_models = 'app/search_engine'
      # When true, Relation#inspect/pretty_print materialize a preview (AR-like).
      @relation_print_materializes = true
      # Controls whether ActiveRecordSyncable uses after_*_commit (safe, default)
      # or after_* (legacy in-transaction) callbacks. Values: :after_commit, :after_save.
      @syncable_callback_timing = :after_commit
    end

    # Whether the engine should avoid network I/O and use an offline client.
    # @return [Boolean]
    def test_mode?
      @test_mode ? true : false
    end

    # Expose schema lifecycle configuration.
    # @return [SearchEngine::Config::SchemaConfig]
    def schema
      @schema ||= SchemaConfig.new
    end

    # Expose grouping UX configuration.
    # @return [SearchEngine::Config::GroupingConfig]
    def grouping
      @grouping ||= GroupingConfig.new
    end

    # Expose selection/hydration configuration.
    # @return [SearchEngine::Config::SelectionConfig]
    def selection
      @selection ||= SelectionConfig.new
    end

    # Expose presets configuration.
    # @return [SearchEngine::Config::PresetsConfig]
    # @see https://nikita-shkoda.mintlify.app/projects/search-engine-for-typesense/v30.1/presets
    def presets
      @presets ||= PresetsConfig.new
    end

    # Assign presets configuration from a compatible object.
    # Accepts a PresetsConfig, a Hash-like, or an object responding to :namespace and/or :enabled (e.g., OpenStruct).
    # Normalizes values on assignment.
    # @param value [Object]
    # @return [void]
    # @see https://nikita-shkoda.mintlify.app/projects/search-engine-for-typesense/v30.1/presets#config-default-preset
    def presets=(value)
      cfg = presets
      if value.is_a?(PresetsConfig)
        @presets = value
        return
      end

      source = if value.respond_to?(:to_h)
                 value.to_h
               else
                 hash = {}
                 hash[:enabled] = value.enabled if value.respond_to?(:enabled)
                 hash[:namespace] = value.namespace if value.respond_to?(:namespace)
                 hash[:locked_domains] = value.locked_domains if value.respond_to?(:locked_domains)
                 hash
               end

      if source.key?(:enabled)
        normalized = PresetsConfig.normalize_enabled(source[:enabled])
        cfg.enabled = normalized
      end

      return unless source.key?(:namespace) || source.key?(:locked_domains)

      cfg.namespace = PresetsConfig.normalize_namespace(source[:namespace]) if source.key?(:namespace)
      cfg.locked_domains = source[:locked_domains] if source.key?(:locked_domains)
    end

    # Expose curation configuration.
    # @return [SearchEngine::Config::CurationConfig]
    def curation
      @curation ||= CurationConfig.new
    end

    # Expose global embedding configuration.
    # @return [SearchEngine::Config::EmbeddingConfig]
    def embedding
      @embedding ||= EmbeddingConfig.new
    end

    # Expose observability/logging configuration.
    # @return [SearchEngine::Config::ObservabilityConfig]
    def observability
      @observability ||= ObservabilityConfig.new
    end

    # Expose partitioning configuration.
    # @return [SearchEngine::Config::PartitioningConfig]
    def partitioning
      @partitioning ||= PartitioningConfig.new
    end

    # Expose stale deletes configuration.
    # @return [SearchEngine::Config::StaleDeletesConfig]
    def stale_deletes
      @stale_deletes ||= StaleDeletesConfig.new
    end

    # Expose PostgreSQL outbox configuration.
    # @return [SearchEngine::Config::PostgresOutboxConfig]
    def postgres_outbox
      @postgres_outbox ||= PostgresOutboxConfig.new
    end

    # Expose structured logging configuration.
    #
    # By default `mode` is nil which disables the structured `LoggingSubscriber`.
    # Opt-in by setting `config.logging.mode = :compact` (or `:json`).
    # @return [OpenStruct]
    def logging
      require 'ostruct'
      @logging ||= OpenStruct.new(mode: nil, level: :info, sample: 1.0, logger: logger)
    end

    # Expose OpenTelemetry configuration. Optional and disabled by default.
    # @return [OpenStruct]
    def opentelemetry
      require 'ostruct'
      @opentelemetry ||= OpenStruct.new(enabled: false, service_name: 'search_engine')
    end

    # Assign OpenTelemetry configuration from a compatible object.
    # Accepts an OpenStruct, a Hash-like, or an object responding to :enabled, :service_name.
    # @param value [Object]
    # @return [void]
    def opentelemetry=(value)
      require 'ostruct'
      if value.is_a?(OpenStruct)
        @opentelemetry = value
        return
      end

      source = if value.respond_to?(:to_h)
                 value.to_h
               else
                 hash = {}
                 hash[:enabled] = value.enabled if value.respond_to?(:enabled)
                 hash[:service_name] = value.service_name if value.respond_to?(:service_name)
                 hash
               end

      otel = opentelemetry
      otel.enabled = (source[:enabled] ? true : false) if source.key?(:enabled)
      return unless source.key?(:service_name)

      otel.service_name = (source[:service_name].to_s.empty? ? 'search_engine' : source[:service_name])
    end

    # Assign curation configuration from a compatible object.
    # Accepts a CurationConfig, a Hash-like, or an object responding to :max_pins, :max_hidden, :id_regex.
    # Validates basic types on assignment.
    # @param value [Object]
    # @return [void]
    def curation=(value)
      cfg = curation
      if value.is_a?(CurationConfig)
        @curation = value
        return
      end

      source = if value.respond_to?(:to_h)
                 value.to_h
               else
                 hash = {}
                 hash[:max_pins] = value.max_pins if value.respond_to?(:max_pins)
                 hash[:max_hidden] = value.max_hidden if value.respond_to?(:max_hidden)
                 hash[:id_regex] = value.id_regex if value.respond_to?(:id_regex)
                 hash
               end

      if source.key?(:max_pins)
        pins = source[:max_pins]
        unless pins.nil? || pins.is_a?(Integer)
          raise ArgumentError, "curation.max_pins must be an Integer (got #{pins.class})"
        end

        cfg.max_pins = pins if pins
      end

      if source.key?(:max_hidden)
        hid = source[:max_hidden]
        unless hid.nil? || hid.is_a?(Integer)
          raise ArgumentError, "curation.max_hidden must be an Integer (got #{hid.class})"
        end

        cfg.max_hidden = hid if hid
      end

      return unless source.key?(:id_regex)

      rx = source[:id_regex]
      raise ArgumentError, "curation.id_regex must be a Regexp (got #{rx.class})" unless rx.is_a?(Regexp)

      cfg.id_regex = rx
    end

    # Expose indexer configuration.
    # @return [SearchEngine::Config::IndexerConfig]
    def indexer
      @indexer ||= IndexerConfig.new
    end

    # Expose sources configuration.
    # @return [SearchEngine::Config::SourcesConfig]
    def sources
      @sources ||= SourcesConfig.new
    end

    # Expose mapper configuration.
    # @return [SearchEngine::Config::MapperConfig]
    def mapper
      @mapper ||= MapperConfig.new
    end

    # Apply ENV values to any attribute, with control over overriding.
    #
    # @param env [#[]] environment-like object
    # @param override_existing [Boolean] when true, overwrite current values
    # @return [self]
    def hydrate_from_env!(env = ENV, override_existing: false)
      set_if_present(:host, env['TYPESENSE_HOST'], override_existing)
      set_if_present(:port, integer_or_nil(env['TYPESENSE_PORT']), override_existing)
      set_if_present(:protocol, env['TYPESENSE_PROTOCOL'], override_existing)
      set_if_present(:api_key, env['TYPESENSE_API_KEY'], override_existing)
      # Accept TYPESENSE_STRICT_FIELDS as 'true'/'false' when provided
      val = env['TYPESENSE_STRICT_FIELDS']
      if !val.nil? && val.is_a?(String) && !val.strip.empty?
        normalized = %w[1 true yes on].include?(val.to_s.strip.downcase)
        set_if_present(:strict_fields, normalized, override_existing)
      end
      test_mode_val = normalize_boolean(env['SEARCH_ENGINE_TEST_MODE'])
      offline_val = normalize_boolean(env['SEARCH_ENGINE_OFFLINE'])
      normalized = test_mode_val.nil? ? offline_val : test_mode_val
      set_if_present(:test_mode, normalized, override_existing) unless normalized.nil?
      self
    end

    # Validate obvious misconfigurations.
    #
    # @raise [ArgumentError] if a field is invalid
    # @return [true]
    def validate!
      errors = []
      errors.concat(SearchEngine::Config::Validators.validate_protocol(protocol))
      errors.concat(SearchEngine::Config::Validators.validate_host(host))
      errors.concat(SearchEngine::Config::Validators.validate_port(port))
      errors.concat(
        SearchEngine::Config::Validators.validate_callable(schema.around_rebuild, name: 'schema.around_rebuild')
      )
      errors.concat(
        SearchEngine::Config::Validators.validate_dispatch_mode(indexer.dispatch, name: 'indexer.dispatch')
      )
      errors.concat(
        SearchEngine::Config::Validators.validate_dispatch_mode(
          indexer.partition_execution,
          name: 'indexer.partition_execution'
        )
      )
      raise ArgumentError, errors.join(', ') unless errors.empty?

      true
    end

    # Log a one-time warning for incomplete non-fatal fields.
    # @return [void]
    def warn_if_incomplete!
      return if @warned_incomplete

      missing = []
      missing << 'api_key' if string_blank?(api_key)
      missing << 'default_query_by' if string_blank?(default_query_by)

      if missing.empty?
        # no-op
      else
        (logger || default_logger).warn(
          "[search_engine] configuration incomplete: missing #{missing.join(', ')}"
        )
      end

      @warned_incomplete = true
      nil
    end

    # Hash representation of the configuration.
    # Secrets are not redacted here.
    # @return [Hash]
    def to_h
      {
        api_key: api_key,
        host: host,
        port: port,
        protocol: protocol,
        timeout_ms: timeout_ms,
        open_timeout_ms: open_timeout_ms,
        retries: retries,
        logger: !logger.nil?,
        default_query_by: default_query_by,
        default_infix: default_infix,
        use_cache: use_cache ? true : false,
        cache_ttl_s: cache_ttl_s,
        strict_fields: strict_fields ? true : false,
        test_mode: test_mode? || false,
        multi_search_limit: multi_search_limit,
        default_console_model: (
          default_console_model.respond_to?(:name) ? default_console_model.name : default_console_model
        ),
        search_engine_models: search_engine_models,
        schema: schema_hash_for_to_h,
        indexer: indexer_hash_for_to_h,
        sources: sources_hash_for_to_h,
        mapper: mapper_hash_for_to_h,
        partitioning: partitioning_hash_for_to_h,
        postgres_outbox: postgres_outbox_hash_for_to_h,
        observability: observability_hash_for_to_h,
        selection: selection_hash_for_to_h,
        presets: presets_hash_for_to_h,
        curation: curation_hash_for_to_h,
        embedding: embedding_hash_for_to_h,
        relation_print_materializes: relation_print_materializes ? true : false,
        syncable_callback_timing: syncable_callback_timing
      }
    end

    # Hash representation with secrets redacted.
    # @return [Hash]
    def to_h_redacted
      redacted = to_h.dup
      redacted[:api_key] = '[REDACTED]' unless string_blank?(api_key)
      redacted[:embedding] = redacted[:embedding].merge(api_key: '[REDACTED]') unless string_blank?(embedding.api_key)
      redacted
    end

    private

    def schema_hash_for_to_h
      {
        retention: { keep_last: schema.retention.keep_last },
        around_rebuild: schema.around_rebuild
      }
    end

    def indexer_hash_for_to_h
      {
        batch_size: indexer.batch_size,
        timeout_ms: indexer.timeout_ms,
        retries: indexer.retries,
        gzip: indexer.gzip ? true : false,
        dispatch: indexer.dispatch,
        queue_name: indexer.queue_name,
        partition_execution: indexer.partition_execution,
        partition_queue_name: indexer.partition_queue_name,
        partition_poll_interval_s: indexer.partition_poll_interval_s,
        partition_timeout_s: indexer.partition_timeout_s,
        partition_run_ttl_s: indexer.partition_run_ttl_s,
        partition_run_store: indexer.partition_run_store,
        estimate_progress: indexer.estimate_progress
      }
    end

    def sources_hash_for_to_h
      {
        active_record: {
          batch_size: sources.active_record.batch_size,
          readonly: sources.active_record.readonly ? true : false,
          use_transaction: sources.active_record.use_transaction ? true : false
        },
        sql: {
          fetch_size: sources.sql.fetch_size,
          statement_timeout_ms: sources.sql.statement_timeout_ms,
          row_shape: sources.sql.row_shape
        },
        lambda: {
          max_batch_size_hint: sources.lambda.max_batch_size_hint
        }
      }
    end

    def mapper_hash_for_to_h
      {
        strict_unknown_keys: mapper.strict_unknown_keys ? true : false,
        coercions: mapper.coercions,
        max_error_samples: mapper.max_error_samples
      }
    end

    def partitioning_hash_for_to_h
      {
        before_hook_timeout_ms: partitioning.before_hook_timeout_ms,
        after_hook_timeout_ms: partitioning.after_hook_timeout_ms,
        max_error_samples: partitioning.max_error_samples
      }
    end

    def postgres_outbox_hash_for_to_h
      {
        enabled: postgres_outbox.enabled ? true : false,
        table_name: postgres_outbox.table_name,
        delivery_table_name: postgres_outbox.delivery_table_name,
        drain_slot_table_name: postgres_outbox.drain_slot_table_name,
        materialization_cursor_table_name: postgres_outbox.materialization_cursor_table_name,
        channel: postgres_outbox.channel,
        queue_name: postgres_outbox.queue_name,
        batch_size: postgres_outbox.batch_size,
        batch_sizes: postgres_outbox.batch_sizes,
        max_attempts: postgres_outbox.max_attempts,
        poll_interval_s: postgres_outbox.poll_interval_s,
        listener_wait_timeout_s: postgres_outbox.listener_wait_timeout_s,
        processing_timeout_s: postgres_outbox.processing_timeout_s,
        retention_s: postgres_outbox.retention_s,
        advisory_lock: postgres_outbox.advisory_lock ? true : false,
        advisory_lock_key: postgres_outbox.advisory_lock_key,
        listener_enabled: postgres_outbox.listener_enabled,
        collection_processors: postgres_outbox.collection_processors,
        retry_backoff: postgres_outbox.retry_backoff,
        delivery_targets: postgres_outbox.delivery_targets,
        drain_target_parallelism: postgres_outbox.drain_target_parallelism,
        drain_job_max_batches: postgres_outbox.drain_job_max_batches,
        drain_job_max_runtime_s: postgres_outbox.drain_job_max_runtime_s,
        clear_cache_after_write: postgres_outbox.clear_cache_after_write ? true : false
      }
    end

    def observability_hash_for_to_h
      {
        enabled: observability.enabled ? true : false,
        log_format: observability.log_format,
        max_message_length: observability.max_message_length,
        include_error_messages: observability.include_error_messages ? true : false,
        emit_legacy_event_aliases: observability.emit_legacy_event_aliases ? true : false,
        redact_vectors: observability.redact_vectors ? true : false
      }
    end

    def selection_hash_for_to_h
      {
        strict_missing: selection.strict_missing ? true : false
      }
    end

    def presets_hash_for_to_h
      {
        enabled: presets.enabled ? true : false,
        namespace: presets.namespace,
        locked_domains: presets.locked_domains
      }
    end

    def curation_hash_for_to_h
      {
        max_pins: curation.max_pins,
        max_hidden: curation.max_hidden,
        id_regex: curation.id_regex.inspect
      }
    end

    def embedding_hash_for_to_h
      {
        model: embedding.model,
        api_key: embedding.api_key,
        model_config: embedding.model_config,
        weights_sum_tolerance: embedding.weights_sum_tolerance
      }
    end

    def default_strict_fields
      if defined?(::Rails)
        !::Rails.env.production?
      else
        true
      end
    end

    def default_test_mode(env)
      if defined?(::Rails)
        ::Rails.env.test?
      else
        env_value = env['RACK_ENV'] || env['RAILS_ENV']
        env_value.to_s.strip.downcase == 'test'
      end
    rescue StandardError
      false
    end

    def default_logger
      if defined?(::Rails)
        ::Rails.logger
      else
        require 'logger'
        Logger.new($stdout)
      end
    end

    def integer_or_nil(val)
      return nil if val.nil? || (val.is_a?(String) && val.strip.empty?)

      Integer(val)
    rescue ArgumentError, TypeError
      nil
    end

    def set_if_present(attr, value, override_existing)
      return unless !value.nil? && (override_existing || instance_variable_get(:@warned_incomplete) == false)

      current = public_send(attr)
      return unless override_existing || current.nil? || (current.is_a?(String) && current.strip.empty?)

      public_send("#{attr}=", value)
    end

    def string_blank?(value)
      value.nil? || (value.respond_to?(:strip) && value.strip.empty?)
    end

    def normalize_boolean(value)
      return nil if value.nil?

      str = value.to_s.strip
      return nil if str.empty?

      downcased = str.downcase
      return true if %w[1 true yes on].include?(downcased)
      return false if %w[0 false no off].include?(downcased)

      nil
    end

    def validate_protocol
      SearchEngine::Config::Validators.validate_protocol(protocol)
    end

    def validate_host
      SearchEngine::Config::Validators.validate_host(host)
    end

    def validate_port
      SearchEngine::Config::Validators.validate_port(port)
    end

    def validate_timeouts
      SearchEngine::Config::Validators.validate_timeouts(timeout_ms, open_timeout_ms)
    end

    def validate_retries
      SearchEngine::Config::Validators.validate_retries(retries)
    end

    def retries_valid_shape?
      SearchEngine::Config::Validators.retries_valid_shape?(retries)
    end

    def validate_cache
      SearchEngine::Config::Validators.validate_cache(cache_ttl_s)
    end

    def validate_multi_search_limit
      SearchEngine::Config::Validators.validate_multi_search_limit(multi_search_limit)
    end

    def validate_presets
      SearchEngine::Config::Validators.validate_presets(presets)
    end

    public

    # Typesense transport sub-config and forwarders (public API preserved)
    # @return [SearchEngine::Config::Typesense]
    def typesense
      @typesense ||= SearchEngine::Config::Typesense.new
    end

    def api_key
      typesense.api_key
    end

    def api_key=(value)
      typesense.api_key = value
    end

    def host
      typesense.host
    end

    def host=(value)
      typesense.host = value
    end

    def port
      typesense.port
    end

    def port=(value)
      typesense.port = value
    end

    def protocol
      typesense.protocol
    end

    def protocol=(value)
      typesense.protocol = value
    end

    def timeout_ms
      typesense.timeout_ms
    end

    def timeout_ms=(value)
      typesense.timeout_ms = value
    end

    def open_timeout_ms
      typesense.open_timeout_ms
    end

    def open_timeout_ms=(value)
      typesense.open_timeout_ms = value
    end

    def retries
      typesense.retries
    end

    def retries=(value)
      typesense.retries = value
    end
  end
end
