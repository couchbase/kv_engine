/*
 *     Copyright 2025-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "ep_parameters.h"

static const std::unordered_set<std::string_view> checkpointParamSet{
        "max_checkpoints",
        "checkpoint_memory_ratio",
        "checkpoint_memory_recovery_upper_mark",
        "checkpoint_memory_recovery_lower_mark",
        "checkpoint_max_size",
        "checkpoint_max_items",
        "checkpoint_destruction_tasks",
};

static const std::unordered_set<std::string_view> flushParamSet{
        // Note: Not directly settable - triggers a bucket quota change
        "max_size",
        // Note: Not directly settable - triggers a bucket quota change
        "cache_size",
        "mem_low_wat_percent",
        "mem_high_wat_percent",
        "backfill_mem_threshold",
        "durability_min_level",
        "durability_impossible_fallback",
        "mutation_mem_ratio",
        "fragmentation_backpressure_enabled",
        "fragmentation_backpressure_min_quota",
        "defragmenter_critical_sleep",
        "exp_pager_enabled",
        "exp_pager_stime",
        "exp_pager_initial_run_time",
        "flusher_total_batch_limit",
        "flush_batch_max_bytes",
        "getl_default_timeout",
        "getl_max_timeout",
        "ht_resize_interval",
        "ht_resize_algo",
        "ht_size",
        "ht_size_decrease_delay",
        "ht_temp_items_allowed_percent",
        "max_item_privileged_bytes",
        "max_item_size",
        "not_locked_returns_tmpfail",
        "access_scanner_enabled",
        "alog_path",
        "alog_max_stored_items",
        "alog_resident_ratio_threshold",
        "alog_sleep_time",
        "alog_task_time",
        "bfilter_fp_prob",
        "bfilter_key_count",
        "paging_visitor_pause_check_count",
        "expiry_visitor_items_only_duration_ms",
        "expiry_visitor_expire_after_visit_duration_ms",
        "item_eviction_age_percentage",
        "item_eviction_freq_counter_age_threshold",
        "item_eviction_initial_mfu_percentile",
        "item_eviction_initial_mfu_update_interval",
        "item_freq_decayer_chunk_duration",
        "item_freq_decayer_percent",
        "primary_warmup_min_items_threshold",
        "primary_warmup_min_memory_threshold",
        "secondary_warmup_min_memory_threshold",
        "secondary_warmup_min_items_threshold",
        "warmup_behavior",
        "bfilter_enabled",
        "bucket_destroy_optimisations",
        "bfilter_residency_threshold",
        "item_compressor_interval",
        "item_compressor_chunk_duration",
        "compaction_max_concurrent_ratio",
        "compaction_max_concurrent_tasks",
        "magma_compaction_max_concurrent_ratio",
        "chk_expel_enabled",
        "dcp_min_compression_ratio",
        "dcp_noop_mandatory_for_v5_features",
        "ephemeral_full_policy",
        "ephemeral_mem_recovery_enabled",
        "ephemeral_mem_recovery_sleep_time",
        "ephemeral_metadata_mark_stale_chunk_duration",
        "ephemeral_metadata_purge_age",
        "ephemeral_metadata_purge_interval",
        "ephemeral_metadata_purge_stale_chunk_duration",
        "fsync_after_every_n_bytes_written",
        "xattr_enabled",
        "compression_mode",
        "min_compression_ratio",
        "max_ttl",
        "mem_used_merge_threshold_percent",
        "retain_erroneous_tombstones",
        "couchstore_tracing",
        "couchstore_write_validation",
        "couchstore_mprotect",
        "allow_sanitize_value_in_deletion",
        "persistent_metadata_purge_age",
        "collections_max_dropped_list_size",
        "collections_max_erase_seqnos",
        "compaction_expiry_fetch_inline",
        "vbucket_mapping_sanity_checking",
        "vbucket_mapping_sanity_checking_error_mode",
        "seqno_persistence_timeout",
        "range_scan_max_continue_tasks",
        "bucket_quota_change_task_poll_interval",
        "range_scan_read_buffer_send_size",
        "range_scan_max_lifetime",
        "item_eviction_strategy",
        "history_retention_seconds",
        "history_retention_bytes",
        "continuous_backup_enabled",
        "continuous_backup_interval",
        "workload_pattern_default",
        /* defragmenter */
        "defragmenter_enabled",
        "defragmenter_interval",
        "defragmenter_age_threshold",
        "defragmenter_chunk_duration",
        "defragmenter_stored_value_age_threshold",
        "defragmenter_mode",
        "defragmenter_auto_lower_threshold",
        "defragmenter_auto_upper_threshold",
        "defragmenter_auto_max_sleep",
        "defragmenter_auto_min_sleep",
        "defragmenter_auto_pid_p",
        "defragmenter_auto_pid_i",
        "defragmenter_auto_pid_d",
        "defragmenter_auto_pid_dt",
        "defragmenter_tasks",
        /* magma_fusion */
        "magma_fusion_logstore_uri",
        "magma_fusion_metadatastore_uri",
        "magma_fusion_upload_interval",
        "magma_fusion_max_upload_interval",
        "magma_fusion_logstore_fragmentation_threshold",
        "magma_fusion_max_log_cleaning_size_ratio",
        "magma_fusion_max_log_size",
        "magma_fusion_max_num_log_files",
        "magma_fusion_orphan_logs_janitor_interval",
        "magma_fusion_state",
        /* magma */
        "magma_fragmentation_percentage",
        "magma_max_base_level_size",
        "magma_max_num_level0_tables",
        "magma_collection_high_seqno_refresh_interval",
        "magma_mem_quota_ratio",
        "magma_enable_block_cache",
        "magma_seq_tree_data_block_size",
        "magma_min_value_block_size_threshold",
        "magma_seq_tree_index_block_size",
        "magma_key_tree_data_block_size",
        "magma_key_tree_index_block_size",
        "magma_per_document_compression_enabled",
        "magma_index_compression_algo",
        "magma_data_compression_algo",
        "magma_compacteddata_compression_algo",
        "magma_enable_index_block_autotuning",
        "magma_enable_data_block_autotuning",
        "magma_expiry_purger_interval",
        "magma_expiry_purger_max_active",
        "monitor_task_interval",
};

static const std::unordered_set<std::string_view> dcpParamSet{
        "dcp_active_stream_inline_checkpoint_item_limit",
        "dcp_backfill_in_progress_per_connection_limit",
        "dcp_consumer_buffer_ratio",
        "dcp_flow_control_buffer_size",
        "connection_manager_interval",
        "connection_cleanup_interval",
        "dcp_enable_noop",
        "dcp_idle_timeout",
        "dcp_noop_tx_interval",
        "dcp_oso_backfill",
        "dcp_oso_backfill_large_value_ratio",
        "dcp_oso_backfill_small_value_ratio",
        "dcp_oso_backfill_small_item_size_threshold",
        "dcp_producer_processor_run_duration_us",
        "dcp_producer_catch_exceptions",
        "dcp_takeover_max_time",
        "dcp_backfill_byte_limit",
        "dcp_backfill_antilag_interval",
        "dcp_oso_max_collections_per_backfill",
        "dcp_backfill_run_duration_limit",
        "dcp_backfill_idle_protection_enabled",
        "dcp_backfill_idle_limit_seconds",
        "dcp_backfill_idle_disk_threshold",
        "dcp_checkpoint_dequeue_limit",
        "dcp_cache_transfer_enabled",
        "dcp_cache_transfer_ht_presize",
        "dcp_cache_transfer_one_visit_per_step",
        "dcp_cache_transfer_visit_duration_ms",
        "dcp_cache_transfer_high_memory_backoff_duration",
        "dcp_cache_transfer_resize_backoff_duration",
        "dcp_cache_transfer_max_batch_bytes",
        "dcp_cache_transfer_max_batch_items",
};

static const std::unordered_set<std::string_view> vbucketParamSet{
        "hlc_drift_ahead_threshold_us",
        "hlc_drift_behind_threshold_us",
        "hlc_max_future_threshold_us",
        "hlc_invalid_strategy",
        "dcp_hlc_invalid_strategy",
};

/// Parameters which are exclusive to the config category.
static const std::unordered_set<std::string_view> extraConfigParamSet{
        "compat_version",
};

static const std::unordered_set<std::string_view> allParamSet = []() {
    std::unordered_set<std::string_view> ret;
    ret.insert(checkpointParamSet.begin(), checkpointParamSet.end());
    ret.insert(flushParamSet.begin(), flushParamSet.end());
    ret.insert(dcpParamSet.begin(), dcpParamSet.end());
    ret.insert(vbucketParamSet.begin(), vbucketParamSet.end());
    ret.insert(extraConfigParamSet.begin(), extraConfigParamSet.end());
    return ret;
}();

bool checkSetParameterCategory(std::string_view key,
                               EngineParamCategory category) {
    switch (category) {
    case EngineParamCategory::Checkpoint:
        return checkpointParamSet.contains(key);
    case EngineParamCategory::Flush:
        return flushParamSet.contains(key);
    case EngineParamCategory::Dcp:
        return dcpParamSet.contains(key);
    case EngineParamCategory::Vbucket:
        return vbucketParamSet.contains(key);
    case EngineParamCategory::Config:
        return allParamSet.contains(key);
    }
    return false;
}

std::unordered_set<std::string_view> getSetParameterKeys() {
    return allParamSet;
}
