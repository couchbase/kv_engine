/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2018-Present Couchbase, Inc.
 *
 *   Use of this software is governed by the Business Source License included
 *   in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
 *   in that file, in accordance with the Business Source License, use of this
 *   software will be governed by the Apache License, Version 2.0, included in
 *   the file licenses/APL2.txt.
 */

#include "magma-kvstore_config.h"

#include "bucket_logger.h"
#include "configuration.h"
#include "ep_engine.h"
#include "error_handler.h"
#include "file_ops_tracker.h"
#include "libmagma/compression.h"
#include "magma-kvstore.h"
#include "magma-kvstore_fs.h"

#include <fmt/args.h>
#include <memcached/server_core_iface.h>
#include <memcached/unit_test_mode.h>
#include <utilities/fusion_utilities.h>

/// A listener class to update MagmaKVSTore related configs at runtime.
class MagmaKVStoreConfig::ConfigChangeListener : public ValueChangedListener {
public:
    ConfigChangeListener(MagmaKVStoreConfig& c) : config(c) {
    }

    void sizeValueChanged(std::string_view key, size_t value) override {
        if (key == "magma_fragmentation_percentage") {
            config.setMagmaFragmentationPercentage(value);
        } else if (key == "persistent_metadata_purge_age") {
            config.setMetadataPurgeAge(value);
            // Reconfigure fusionMaxUploadInterval, as it depends on
            // metadataPurgeAge
            config.setFusionMaxUploadInterval(
                    config.getFusionMaxUploadInterval());
        } else if (key == "magma_seq_tree_data_block_size") {
            config.setMagmaSeqTreeDataBlockSize(value);
        } else if (key == "magma_seq_tree_index_block_size") {
            config.setMagmaSeqTreeIndexBlockSize(value);
        } else if (key == "magma_min_value_block_size_threshold") {
            config.setMagmaMinValueBlockSizeThreshold(value);
        } else if (key == "magma_key_tree_data_block_size") {
            config.setMagmaKeyTreeDataBlockSize(value);
        } else if (key == "magma_key_tree_index_block_size") {
            config.setMagmaKeyTreeIndexBlockSize(value);
        } else if (key == "magma_max_base_level_size") {
            config.setMagmaMaxBaseLevelSize(value);
        } else if (key == "magma_max_num_level0_tables") {
            config.setMagmaMaxNumLevel0Tables(value);
        } else if (key == "continuous_backup_interval") {
            config.setContinousBackupInterval(std::chrono::minutes(value));
        } else if (key == "magma_collection_high_seqno_refresh_interval") {
            config.setMagmaCollectionHighSeqnoRefreshInterval(
                    std::chrono::seconds(value));
        } else if (key == "magma_fusion_upload_interval") {
            config.setFusionUploadInterval(std::chrono::seconds(value));
        } else if (key == "magma_fusion_max_upload_interval") {
            config.setFusionMaxUploadInterval(std::chrono::seconds(value));
        } else if (key == "magma_fusion_max_log_size") {
            config.setFusionMaxLogSize(value);
        } else if (key == "magma_fusion_max_num_log_files") {
            config.setFusionMaxNumLogFiles(value);
        } else if (key == "magma_fusion_orphan_logs_janitor_interval") {
            config.setFusionOrphanLogsJanitorInterval(
                    std::chrono::seconds(value));
        } else if (key == "magma_expiry_purger_interval") {
            config.setMagmaExpiryPurgerInterval(std::chrono::seconds(value));
        } else if (key == "magma_expiry_purger_max_active") {
            config.setMagmaExpiryPurgerMaxActive(value);
        }
    }

    void floatValueChanged(std::string_view key, float value) override {
        if (key == "magma_mem_quota_ratio") {
            config.setMagmaMemQuotaRatio(value);
        } else if (key == "magma_fusion_logstore_fragmentation_threshold") {
            config.setFusionLogstoreFragmentationThreshold(value);
        } else if (key == "magma_fusion_max_log_cleaning_size_ratio") {
            config.setFusionMaxLogCleaningSizeRatio(value);
        }
    }

    void stringValueChanged(std::string_view key, const char* value) override {
        if (key == "vbucket_mapping_sanity_checking_error_mode") {
            config.setVBucketMappingErrorHandlingMethod(
                    cb::getErrorHandlingMethod(value));
        } else if (key == "magma_fusion_logstore_uri") {
            config.setFusionLogstoreURI(value);
        } else if (key == "magma_fusion_metadatastore_uri") {
            config.setFusionMetadatastoreURI(value);
        } else if (key == "magma_index_compression_algo") {
            config.setMagmaIndexCompressionAlgo(value);
        } else if (key == "magma_data_compression_algo") {
            config.setMagmaDataCompressionAlgo(value);
        } else if (key == "magma_compacteddata_compression_algo") {
            config.setMagmaCompactedDataCompressionAlgo(value);
        }
    }

    void booleanValueChanged(std::string_view key, bool b) override {
        if (key == "vbucket_mapping_sanity_checking") {
            config.setSanityCheckVBucketMapping(b);
        } else if (key == "magma_enable_block_cache") {
            config.setMagmaEnableBlockCache(b);
        } else if (key == "magma_per_document_compression_enabled") {
            config.setPerDocumentCompressionEnabled(b);
        } else if (key == "magma_enable_index_block_autotuning") {
            config.setMagmaEnableIndexBlockAutotuning(b);
        } else if (key == "magma_enable_data_block_autotuning") {
            config.setMagmaEnableDataBlockAutotuning(b);
        } else if (key == "continuous_backup_enabled") {
            config.setContinousBackupEnabled(b);
        }
    }

private:
    MagmaKVStoreConfig& config;
};

MagmaKVStoreConfig::MagmaKVStoreConfig(Configuration& config,
                                       std::string_view backend,
                                       uint16_t numShards,
                                       uint16_t shardid)
    : KVStoreConfig(config, backend, numShards, shardid) {
    bucketQuota = config.getMaxSize();
    magmaMemoryQuotaLowWaterMarkRatio =
            config.getMagmaMemQuotaLowWatermarkRatio();
    magmaDeleteMemtableWritecache = config.getMagmaDeleteMemtableWritecache();
    magmaDeleteFragRatio = config.getMagmaDeleteFragRatio();
    magmaMaxCheckpoints = config.getMagmaMaxCheckpoints();
    magmaMaxBaseLevelSize = config.getMagmaMaxBaseLevelSize();
    magmaMaxNumLevel0Tables = config.getMagmaMaxNumLevel0Tables();
    magmaCheckpointInterval =
            std::chrono::milliseconds(1s * config.getMagmaCheckpointInterval());
    magmaMinCheckpointInterval = std::chrono::milliseconds(
            1s * config.getMagmaMinCheckpointInterval());
    magmaCheckpointThreshold = config.getMagmaCheckpointThreshold();
    magmaHeartbeatInterval =
            std::chrono::milliseconds(1s * config.getMagmaHeartbeatInterval());
    magmaMemQuotaRatio = config.getMagmaMemQuotaRatio();
    magmaWriteCacheRatio = config.getMagmaWriteCacheRatio();
    magmaMaxWriteCache = config.getMagmaMaxWriteCache();
    magmaEnableDirectIo = config.isMagmaEnableDirectIo();
    magmaInitialWalBufferSize = config.getMagmaInitialWalBufferSize();
    magmaSyncEveryBatch = config.isMagmaSyncEveryBatch();
    magmaEnableUpsert = config.isMagmaEnableUpsert();
    magmaExpiryFragThreshold = config.getMagmaExpiryFragThreshold();
    magmaExpiryPurgerInterval =
            std::chrono::seconds(config.getMagmaExpiryPurgerInterval());
    magmaExpiryPurgerMaxActive = config.getMagmaExpiryPurgerMaxActive();
    magmaEnableBlockCache = config.isMagmaEnableBlockCache();
    magmaFragmentationPercentage = config.getMagmaFragmentationPercentage();
    magmaMaxRecoveryBytes = config.getMagmaMaxRecoveryBytes();
    magmaMaxLevel0TTL =
            std::chrono::seconds(1s * config.getMagmaMaxLevel0Ttl());
    metadataPurgeAge = config.getPersistentMetadataPurgeAge();
    magmaBloomFilterAccuracy = config.getMagmaBloomFilterAccuracy();
    magmaBloomFilterAccuracyForBottomLevel =
            config.getMagmaBloomFilterAccuracyForBottomLevel();
    magmaEnableWAL = config.isMagmaEnableWal();
    magmaEnableMemoryOptimizedWrites =
            config.isMagmaEnableMemoryOptimizedWrites();
    magmaEnableGroupCommit = config.isMagmaEnableGroupCommit();
    magmaGroupCommitMaxSyncWaitDuration = std::chrono::milliseconds(
            config.getMagmaGroupCommitMaxSyncWaitDurationMs());
    magmaGroupCommitMaxTransactionCount =
            config.getMagmaGroupCommitMaxTransactionCount();

    auto indexAlgo = config.getMagmaIndexCompressionAlgoString();
    if (auto [status, type] = magma::CompressionType::Create(indexAlgo);
        status) {
        magmaIndexCompressionAlgo = std::move(indexAlgo);
    } else {
        EP_LOG_WARN_CTX("Failed to create index compression type",
                        {"param", "magma_index_compression_algo"},
                        {"value", indexAlgo},
                        {"error", status.Message()});
    }

    auto dataAlgo = config.getMagmaDataCompressionAlgoString();
    if (auto [status, type] = magma::CompressionType::Create(dataAlgo);
        status) {
        magmaDataCompressionAlgo = std::move(dataAlgo);
    } else {
        EP_LOG_WARN_CTX("Failed to create data compression type",
                        {"param", "magma_data_compression_algo"},
                        {"value", dataAlgo},
                        {"error", status.Message()});
    }

    auto compactedAlgo = config.getMagmaCompacteddataCompressionAlgoString();
    if (auto [status, type] = magma::CompressionType::Create(compactedAlgo);
        status) {
        magmaCompactedDataCompressionAlgo = std::move(compactedAlgo);
    } else {
        EP_LOG_WARN_CTX("Failed to create compacted data compression type",
                        {"param", "magma_compacteddata_compression_algo"},
                        {"value", compactedAlgo},
                        {"error", status.Message()});
    }

    perDocumentCompressionEnabled =
            config.isMagmaPerDocumentCompressionEnabled();
    magmaEnableIndexBlockAutotuning.store(
            config.isMagmaEnableIndexBlockAutotuning());
    magmaEnableDataBlockAutotuning.store(
            config.isMagmaEnableDataBlockAutotuning());
    magmaSeqTreeDataBlockSize = config.getMagmaSeqTreeDataBlockSize();
    magmaMinValueBlockSizeThreshold =
            config.getMagmaMinValueBlockSizeThreshold();
    magmaSeqTreeIndexBlockSize = config.getMagmaSeqTreeIndexBlockSize();
    magmaKeyTreeDataBlockSize = config.getMagmaKeyTreeDataBlockSize();
    magmaKeyTreeIndexBlockSize = config.getMagmaKeyTreeIndexBlockSize();

    fileOpsTracker = &FileOpsTracker::instance();
    magmaCfg.FSHook = [this](auto& fs) {
        fs = getMagmaTrackingFileSystem(*fileOpsTracker, fs);
    };

    config.addValueChangedListener(
            "magma_enable_block_cache",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_fragmentation_percentage",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "persistent_metadata_purge_age",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_mem_quota_ratio",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_seq_tree_data_block_size",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_min_value_block_size_threshold",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_seq_tree_index_block_size",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_key_tree_data_block_size",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_key_tree_index_block_size",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_max_base_level_size",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_max_num_level0_tables",
            std::make_unique<ConfigChangeListener>(*this));

    sanityCheckVBucketMapping = config.isVbucketMappingSanityChecking();
    vBucketMappingErrorHandlingMethod = cb::getErrorHandlingMethod(
            config.getVbucketMappingSanityCheckingErrorModeString());

    config.addValueChangedListener(
            "vbucket_mapping_sanity_checking",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "vbucket_mapping_sanity_checking_error_mode",
            std::make_unique<ConfigChangeListener>(*this));

    config.addValueChangedListener(
            "magma_per_document_compression_enabled",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_index_compression_algo",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_data_compression_algo",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_compacteddata_compression_algo",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_enable_index_block_autotuning",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_enable_data_block_autotuning",
            std::make_unique<ConfigChangeListener>(*this));

    continuousBackupEnabled = config.isContinuousBackupEnabled();
    config.addValueChangedListener(
            "continuous_backup_enabled",
            std::make_unique<ConfigChangeListener>(*this));

    continuousBackupInterval =
            std::chrono::minutes(config.getContinuousBackupInterval());
    magmaCfg.BackupInterval = continuousBackupInterval.load();
    config.addValueChangedListener(
            "continuous_backup_interval",
            std::make_unique<ConfigChangeListener>(*this));

    magmaCollectionHighSeqnoRefreshInterval = std::chrono::seconds(
            config.getMagmaCollectionHighSeqnoRefreshInterval());
    config.addValueChangedListener(
            "magma_collection_high_seqno_refresh_interval",
            std::make_unique<ConfigChangeListener>(*this));

    std::filesystem::path dbName = config.getDbname();

    continuousBackupPath = std::filesystem::weakly_canonical(
            dbName / config.getContinuousBackupPath() / config.getUuid());

    magmaCfg.OnBackupCallback = [this](auto vbid, auto& snapshot) {
        Expects(store);
        return store->onContinuousBackupCallback(Vbid(vbid), snapshot);
    };

    historyRetentionTime =
            std::chrono::seconds(config.getHistoryRetentionSeconds());
    historyRetentionSize = config.getHistoryRetentionBytes();

    fusionLogstoreURI = config.getMagmaFusionLogstoreUri();
    config.addValueChangedListener(
            "magma_fusion_logstore_uri",
            std::make_unique<ConfigChangeListener>(*this));

    fusionMetadatastoreURI = config.getMagmaFusionMetadatastoreUri();
    config.addValueChangedListener(
            "magma_fusion_metadatastore_uri",
            std::make_unique<ConfigChangeListener>(*this));

    fusionNamespace = generateFusionNamespace(config.getUuid());
    fusionUploadInterval =
            std::chrono::seconds(config.getMagmaFusionUploadInterval());

    fusionUploadInterval =
            std::chrono::seconds(config.getMagmaFusionUploadInterval());
    config.addValueChangedListener(
            "magma_fusion_upload_interval",
            std::make_unique<ConfigChangeListener>(*this));

    const auto interval = std::min(
            config.getMagmaFusionMaxUploadInterval(),
            static_cast<size_t>(0.25 * config.getPersistentMetadataPurgeAge()));
    fusionMaxUploadInterval = std::chrono::seconds(interval);
    config.addValueChangedListener(
            "magma_fusion_max_upload_interval",
            std::make_unique<ConfigChangeListener>(*this));

    fusionLogstoreFragmentationThreshold =
            config.getMagmaFusionLogstoreFragmentationThreshold();
    config.addValueChangedListener(
            "magma_fusion_logstore_fragmentation_threshold",
            std::make_unique<ConfigChangeListener>(*this));

    fusionMaxLogCleaningSizeRatio =
            config.getMagmaFusionMaxLogCleaningSizeRatio();
    config.addValueChangedListener(
            "magma_fusion_max_log_cleaning_size_ratio",
            std::make_unique<ConfigChangeListener>(*this));

    fusionMaxLogSize = config.getMagmaFusionMaxLogSize();
    config.addValueChangedListener(
            "magma_fusion_max_log_size",
            std::make_unique<ConfigChangeListener>(*this));

    fusionMaxNumLogFiles = config.getMagmaFusionMaxNumLogFiles();
    config.addValueChangedListener(
            "magma_fusion_max_num_log_files",
            std::make_unique<ConfigChangeListener>(*this));

    fusionOrphanLogsJanitorInterval = std::chrono::seconds(
            config.getMagmaFusionOrphanLogsJanitorInterval());
    config.addValueChangedListener(
            "magma_fusion_orphan_logs_janitor_interval",
            std::make_unique<ConfigChangeListener>(*this));

    config.addValueChangedListener(
            "magma_expiry_purger_interval",
            std::make_unique<ConfigChangeListener>(*this));
    config.addValueChangedListener(
            "magma_expiry_purger_max_active",
            std::make_unique<ConfigChangeListener>(*this));
}

void MagmaKVStoreConfig::setStore(MagmaKVStore* store) {
    this->store = store;
}

void MagmaKVStoreConfig::setFusionMaxLogCleaningSizeRatio(float ratio) {
    Expects(store);
    fusionMaxLogCleaningSizeRatio.store(ratio);
    store->setMagmaFusionMaxLogCleaningSizeRatio(ratio);
}

void MagmaKVStoreConfig::setFusionMaxLogSize(size_t value) {
    Expects(store);
    fusionMaxLogSize.store(value);
    store->setMagmaFusionMaxLogSize(value);
}

void MagmaKVStoreConfig::setFusionMaxNumLogFiles(size_t value) {
    Expects(store);
    fusionMaxNumLogFiles.store(value);
    store->setMagmaFusionMaxNumLogFiles(value);
}

void MagmaKVStoreConfig::setFusionOrphanLogsJanitorInterval(
        std::chrono::seconds value) {
    Expects(store);
    fusionOrphanLogsJanitorInterval.store(value);
    store->setMagmaFusionOrphanLogsJanitorInterval(value);
}

void MagmaKVStoreConfig::setFusionLogstoreFragmentationThreshold(float value) {
    Expects(store);
    fusionLogstoreFragmentationThreshold.store(value);
    store->setMagmaFusionLogstoreFragmentationThreshold(value);
}

std::string MagmaKVStoreConfig::getFusionLogstoreURI() const {
    return *fusionLogstoreURI.rlock();
}

void MagmaKVStoreConfig::setFusionLogstoreURI(std::string_view uri) {
    Expects(store);
    fusionLogstoreURI = std::string{uri};
    store->setFusionLogStoreURI(uri);
}

std::string MagmaKVStoreConfig::getFusionMetadatastoreURI() const {
    return *fusionMetadatastoreURI.rlock();
}

void MagmaKVStoreConfig::setFusionMetadatastoreURI(std::string_view uri) {
    Expects(store);
    fusionMetadatastoreURI = std::string{uri};
    store->setFusionMetadataStoreURI(uri);
}

void MagmaKVStoreConfig::setFusionUploadInterval(std::chrono::seconds value) {
    Expects(store);
    fusionUploadInterval.store(value);
    store->setMagmaFusionUploadInterval(value);
}

void MagmaKVStoreConfig::setFusionMaxUploadInterval(
        std::chrono::seconds value) {
    Expects(store);
    const auto interval = std::min(value,
                                   std::chrono::seconds(static_cast<size_t>(
                                           0.25 * getMetadataPurgeAge())));
    fusionMaxUploadInterval.store(interval);
    store->setMagmaFusionMaxUploadInterval(interval);
}

void MagmaKVStoreConfig::setMagmaExpiryPurgerInterval(
        std::chrono::seconds value) {
    Expects(store);
    magmaExpiryPurgerInterval.store(value);
    store->setMagmaExpiryPurgerInterval(value);
}

void MagmaKVStoreConfig::setMagmaExpiryPurgerMaxActive(size_t value) {
    Expects(store);
    magmaExpiryPurgerMaxActive.store(value);
    store->setMagmaExpiryPurgerMaxActive(value);
}

void MagmaKVStoreConfig::setMagmaFragmentationPercentage(size_t value) {
    Expects(store);
    magmaFragmentationPercentage.store(value);
    store->setMagmaFragmentationPercentage(value);
}

void MagmaKVStoreConfig::setMagmaMaxBaseLevelSize(size_t value) {
    Expects(store);
    magmaMaxBaseLevelSize.store(value);
    store->setMagmaMaxBaseLevelSize(value);
}

void MagmaKVStoreConfig::setMagmaMaxNumLevel0Tables(size_t value) {
    Expects(store);
    magmaMaxNumLevel0Tables.store(value);
    store->setMagmaMaxNumLevel0Tables(value);
}

void MagmaKVStoreConfig::setBucketQuota(size_t value) {
    // Just update the cached value, the update to magma is driven via the
    // engine.
    bucketQuota.store(value);
}

void MagmaKVStoreConfig::setMagmaMemQuotaRatio(float value) {
    Expects(store);
    magmaMemQuotaRatio.store(value);
    store->setMaxDataSize(bucketQuota);
}

void MagmaKVStoreConfig::setMagmaEnableBlockCache(bool enable) {
    Expects(store);
    magmaEnableBlockCache.store(enable);
    store->setMagmaEnableBlockCache(enable);
}

void MagmaKVStoreConfig::setMagmaSeqTreeDataBlockSize(size_t value) {
    Expects(store);
    magmaSeqTreeDataBlockSize.store(value);
    store->setMagmaSeqTreeDataBlockSize(value);
}

void MagmaKVStoreConfig::setMagmaMinValueBlockSizeThreshold(size_t value) {
    Expects(store);
    magmaMinValueBlockSizeThreshold.store(value);
    store->setMagmaMinValueBlockSizeThreshold(value);
}

void MagmaKVStoreConfig::setMagmaSeqTreeIndexBlockSize(size_t value) {
    Expects(store);
    magmaSeqTreeIndexBlockSize.store(value);
    store->setMagmaSeqTreeIndexBlockSize(value);
}

void MagmaKVStoreConfig::setMagmaKeyTreeDataBlockSize(size_t value) {
    Expects(store);
    magmaKeyTreeDataBlockSize.store(value);
    store->setMagmaKeyTreeDataBlockSize(value);
}

void MagmaKVStoreConfig::setMagmaKeyTreeIndexBlockSize(size_t value) {
    Expects(store);
    magmaKeyTreeIndexBlockSize.store(value);
    store->setMagmaKeyTreeIndexBlockSize(value);
}

void MagmaKVStoreConfig::setMagmaIndexCompressionAlgo(std::string value) {
    if (auto [status, type] = magma::CompressionType::Create(value); !status) {
        throw std::runtime_error(fmt::format(
                "Invalid value '{}' for magma_index_compression_algo", value));
    }
    magmaIndexCompressionAlgo = std::move(value);
    updateCompressionConfig();
}

void MagmaKVStoreConfig::setMagmaDataCompressionAlgo(std::string value) {
    if (auto [status, type] = magma::CompressionType::Create(value); !status) {
        throw std::runtime_error(fmt::format(
                "Invalid value '{}' for magma_data_compression_algo", value));
    }
    magmaDataCompressionAlgo = std::move(value);
    updateCompressionConfig();
}

void MagmaKVStoreConfig::setMagmaCompactedDataCompressionAlgo(
        std::string value) {
    if (auto [status, type] = magma::CompressionType::Create(value); !status) {
        throw std::runtime_error(fmt::format(
                "Invalid value '{}' for magma_compacteddata_compression_algo",
                value));
    }
    magmaCompactedDataCompressionAlgo = std::move(value);
    updateCompressionConfig();
}

void MagmaKVStoreConfig::setMagmaEnableIndexBlockAutotuning(bool value) {
    magmaEnableIndexBlockAutotuning.store(value);
    Expects(store);
    store->setMagmaEnableIndexBlockAutoTuning(value);
}

void MagmaKVStoreConfig::setMagmaEnableDataBlockAutotuning(bool value) {
    magmaEnableDataBlockAutotuning.store(value);
    Expects(store);
    store->setMagmaEnableDataBlockAutoTuning(value);
}

void MagmaKVStoreConfig::updateCompressionConfig() {
    Expects(store);

    auto [indexStatus, index] =
            magma::CompressionType::Create(*magmaIndexCompressionAlgo.lock());
    auto [dataStatus, data] =
            magma::CompressionType::Create(*magmaDataCompressionAlgo.lock());
    auto [compactedStatus, compacted] = magma::CompressionType::Create(
            *magmaCompactedDataCompressionAlgo.lock());

    Expects(indexStatus);
    Expects(dataStatus);
    Expects(compactedStatus);

    magma::CompressionConfig newConfig{index, data, compacted};

    store->setMagmaCompressionConfig(newConfig);
}

void MagmaKVStoreConfig::setContinousBackupInterval(
        std::chrono::minutes interval) {
    Expects(store);
    continuousBackupInterval = interval;
    store->setContinuousBackupInterval(interval);
}

void MagmaKVStoreConfig::setMakeDirectoryFn(magma::DirectoryConstructor fn) {
    Expects(isUnitTestMode());
    magmaCfg.FS.MakeDirectory = fn;
}

void MagmaKVStoreConfig::setDefaultFS() {
    magmaCfg.FS = magma::DefaultFileSystem();
}

void MagmaKVStoreConfig::setReadOnly(bool readOnly) {
    setReadOnlyHook();
    magmaCfg.ReadOnly = readOnly;
}
