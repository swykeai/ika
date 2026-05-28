// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: BSD-3-Clause-Clear

use consensus_config::Epoch;
use mysten_metrics::spawn_logged_monitored_task;
use prometheus::{
    IntCounter, IntCounterVec, IntGauge, Registry, register_int_counter_vec_with_registry,
    register_int_counter_with_registry, register_int_gauge_with_registry,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::{sync::mpsc, time::Instant};
use tracing::{error, info, warn};
use typed_store::rocks::safe_drop_db;

struct Metrics {
    last_pruned_db_epoch: IntGauge,
    successfully_pruned_dbs: IntCounter,
    error_pruning_dbs: IntCounterVec,
}

impl Metrics {
    fn new(registry: &Registry, kind: &str) -> Self {
        Self {
            last_pruned_db_epoch: register_int_gauge_with_registry!(
                format!("last_pruned_{kind}_db_epoch"),
                format!("The last epoch for which the {kind} store was pruned"),
                registry
            )
            .unwrap(),
            successfully_pruned_dbs: register_int_counter_with_registry!(
                format!("successfully_pruned_{kind}_dbs"),
                format!("The number of {kind} dbs successfully pruned"),
                registry
            )
            .unwrap(),
            error_pruning_dbs: register_int_counter_vec_with_registry!(
                format!("error_pruning_{kind}_dbs"),
                format!("The number of errors encountered while pruning {kind} dbs"),
                &["mode"],
                registry
            )
            .unwrap(),
        }
    }
}

pub struct ConsensusStorePruner {
    tx_remove: mpsc::Sender<Epoch>,
    _handle: tokio::task::JoinHandle<()>,
}

impl ConsensusStorePruner {
    /// Pruner for the Mysticeti consensus DB layout where each epoch dir is named with the
    /// bare epoch number (e.g. `42/`).
    pub fn new(
        base_path: PathBuf,
        epoch_retention: u64,
        epoch_prune_period: Duration,
        registry: &Registry,
    ) -> Self {
        Self::new_with_filter(
            base_path,
            String::new(),
            "consensus",
            epoch_retention,
            epoch_prune_period,
            registry,
        )
    }

    /// Generalized pruner. `dir_name_prefix` is stripped from each directory name before parsing
    /// the remainder as an epoch number; entries that don't start with the prefix are ignored
    /// (so sibling directories like `perpetual/` are left alone). `kind` is woven into log lines
    /// and metric names — pick a stable string per call site to avoid prometheus registration
    /// collisions.
    pub fn new_with_filter(
        base_path: PathBuf,
        dir_name_prefix: String,
        kind: &'static str,
        epoch_retention: u64,
        epoch_prune_period: Duration,
        registry: &Registry,
    ) -> Self {
        let (tx_remove, mut rx_remove) = mpsc::channel(1);
        let metrics = Metrics::new(registry, kind);

        let _handle = spawn_logged_monitored_task!(async move {
            info!(
                "Starting {kind} store pruner with epoch retention {epoch_retention} and prune period {epoch_prune_period:?}"
            );

            let mut timeout = tokio::time::interval_at(
                Instant::now() + Duration::from_secs(60), // allow some time for the node to boot etc before attempting to prune
                epoch_prune_period,
            );

            // Without this, periodic ticks before the first epoch transition would run with
            // current_epoch=0 and prune nothing — on mainnet that's up to ~24h of dormancy
            // after every restart, during which old epoch dirs accumulate.
            let mut latest_epoch = Self::seed_latest_epoch(&base_path, &dir_name_prefix, kind);
            loop {
                tokio::select! {
                    _ = timeout.tick() => {
                        Self::prune_old_epoch_data(&base_path, &dir_name_prefix, kind, latest_epoch, epoch_retention, &metrics).await;
                    }
                    result = rx_remove.recv() => {
                        if result.is_none() {
                            info!("Closing {kind} store pruner");
                            break;
                        }
                        latest_epoch = result.unwrap();
                        Self::prune_old_epoch_data(&base_path, &dir_name_prefix, kind, latest_epoch, epoch_retention, &metrics).await;
                    }
                }
            }
        });

        Self { tx_remove, _handle }
    }

    /// This method will remove all epoch data stores and directories that are older than the current epoch minus the epoch retention. The method ensures
    /// that always the `current_epoch` data is retained.
    pub async fn prune(&self, current_epoch: Epoch) {
        let result = self.tx_remove.send(current_epoch).await;
        if result.is_err() {
            error!(
                "Error sending message to data removal task for epoch {:?}",
                current_epoch,
            );
        }
    }

    /// Returns the highest epoch number found among prefix-matching directories under
    /// `base_path`, or 0 if the directory can't be read or contains no matching entries.
    /// Used to bootstrap `latest_epoch` so periodic ticks have a meaningful drop boundary
    /// before the first reconfiguration occurs.
    fn seed_latest_epoch(base_path: &Path, dir_name_prefix: &str, kind: &str) -> Epoch {
        let files = match fs::read_dir(base_path) {
            Ok(f) => f,
            Err(e) => {
                info!(
                    "{kind} store pruner could not seed initial epoch from {base_path:?}: {e:?} (will start at 0)"
                );
                return 0;
            }
        };

        let mut max_epoch = 0u64;
        for entry in files.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(rest) = name_str.strip_prefix(dir_name_prefix) else {
                continue;
            };
            if let Ok(epoch) = rest.parse::<u64>() {
                max_epoch = max_epoch.max(epoch);
            }
        }

        info!(
            "{kind} store pruner seeded initial epoch = {max_epoch} from {base_path:?}"
        );
        max_epoch
    }

    async fn prune_old_epoch_data(
        storage_base_path: &PathBuf,
        dir_name_prefix: &str,
        kind: &str,
        current_epoch: Epoch,
        epoch_retention: u64,
        metrics: &Metrics,
    ) {
        let drop_boundary = current_epoch.saturating_sub(epoch_retention);

        info!(
            "{kind} store pruning for current epoch {}. Will remove epochs < {:?}",
            current_epoch, drop_boundary
        );

        // Get all the epoch stores in the base path directory
        let files = match fs::read_dir(storage_base_path) {
            Ok(f) => f,
            Err(e) => {
                error!(
                    "Can not read the files in the {kind} storage path directory for epoch cleanup: {:?}",
                    e
                );
                return;
            }
        };

        // Look for any that are less than the drop boundary and drop
        for file_res in files {
            let f = match file_res {
                Ok(f) => f,
                Err(e) => {
                    error!(
                        "Error while cleaning up {kind} storage of previous epochs: {:?}",
                        e
                    );
                    continue;
                }
            };

            let name = f.file_name();
            let file_name_str = match name.to_str() {
                Some(f) => f,
                None => continue,
            };

            // Strip the configured prefix; skip silently (without an error log) when a sibling
            // directory like `perpetual/` doesn't match, so unrelated entries in the base path
            // are left untouched.
            let epoch_str = match file_name_str.strip_prefix(dir_name_prefix) {
                Some(rest) => rest,
                None => continue,
            };

            let file_epoch = match epoch_str.parse::<u64>() {
                Ok(f) => f,
                Err(e) => {
                    error!(
                        "Could not parse file \"{file_name_str}\" in {kind} storage path into epoch for cleanup: {:?}",
                        e
                    );
                    continue;
                }
            };

            if file_epoch < drop_boundary {
                const WAIT_BEFORE_FORCE_DELETE: Duration = Duration::from_secs(5);
                if let Err(e) = safe_drop_db(f.path(), WAIT_BEFORE_FORCE_DELETE).await {
                    warn!(
                        "Could not prune old {kind} storage \"{:?}\" directory with safe approach. Will fallback to force delete: {:?}",
                        f.path(),
                        e
                    );
                    metrics
                        .error_pruning_dbs
                        .with_label_values(&["safe"])
                        .inc();

                    if let Err(err) = fs::remove_dir_all(f.path()) {
                        error!(
                            "Could not prune old {kind} storage \"{:?}\" directory with force delete: {:?}",
                            f.path(),
                            err
                        );
                        metrics
                            .error_pruning_dbs
                            .with_label_values(&["force"])
                            .inc();
                    } else {
                        info!(
                            "Successfully pruned {kind} epoch storage directory with force delete: {:?}",
                            f.path()
                        );
                        let last_epoch = metrics.last_pruned_db_epoch.get();
                        metrics
                            .last_pruned_db_epoch
                            .set(last_epoch.max(file_epoch as i64));
                        metrics.successfully_pruned_dbs.inc();
                    }
                } else {
                    info!(
                        "Successfully pruned {kind} epoch storage directory: {:?}",
                        f.path()
                    );
                    let last_epoch = metrics.last_pruned_db_epoch.get();
                    metrics
                        .last_pruned_db_epoch
                        .set(last_epoch.max(file_epoch as i64));
                    metrics.successfully_pruned_dbs.inc();
                }
            }
        }

        info!(
            "Completed old {kind} epoch data removal process for epoch {:?}",
            current_epoch
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::epoch::consensus_store_pruner::{ConsensusStorePruner, Metrics};
    use prometheus::Registry;
    use std::fs;
    use tokio::time::sleep;

    #[tokio::test]
    async fn test_remove_old_epoch_data() {
        telemetry_subscribers::init_for_testing();
        let metrics = Metrics::new(&Registry::new(), "consensus");

        {
            // Epoch 0 should not be removed when it's current epoch.
            let epoch_retention = 0;
            let current_epoch = 0;

            let base_directory = tempfile::tempdir().unwrap().keep();

            create_epoch_directories(&base_directory, vec!["0", "other"]);

            ConsensusStorePruner::prune_old_epoch_data(
                &base_directory,
                "",
                "consensus",
                current_epoch,
                epoch_retention,
                &metrics,
            )
            .await;

            let epochs_left = read_epoch_directories(&base_directory, "");

            assert_eq!(epochs_left.len(), 1);
            assert_eq!(epochs_left[0], 0);
        }

        {
            // Every directory should be retained only for 1 epoch. We expect any epoch directories < 99 to be removed.
            let epoch_retention = 1;
            let current_epoch = 100;

            let base_directory = tempfile::tempdir().unwrap().keep();

            create_epoch_directories(&base_directory, vec!["97", "98", "99", "100", "other"]);

            ConsensusStorePruner::prune_old_epoch_data(
                &base_directory,
                "",
                "consensus",
                current_epoch,
                epoch_retention,
                &metrics,
            )
            .await;

            let epochs_left = read_epoch_directories(&base_directory, "");

            assert_eq!(epochs_left.len(), 2);
            assert_eq!(epochs_left[0], 99);
            assert_eq!(epochs_left[1], 100);
        }

        {
            // Every directory should be retained only for 0 epochs. That means only the current epoch directory should be retained and everything else
            // deleted.
            let epoch_retention = 0;
            let current_epoch = 100;

            let base_directory = tempfile::tempdir().unwrap().keep();

            create_epoch_directories(&base_directory, vec!["97", "98", "99", "100", "other"]);

            ConsensusStorePruner::prune_old_epoch_data(
                &base_directory,
                "",
                "consensus",
                current_epoch,
                epoch_retention,
                &metrics,
            )
            .await;

            let epochs_left = read_epoch_directories(&base_directory, "");

            assert_eq!(epochs_left.len(), 1);
            assert_eq!(epochs_left[0], 100);
        }
    }

    #[test]
    fn test_seed_latest_epoch() {
        telemetry_subscribers::init_for_testing();

        // Empty / nonexistent dir → 0.
        let empty = tempfile::tempdir().unwrap().keep();
        assert_eq!(ConsensusStorePruner::seed_latest_epoch(&empty, "", "consensus"), 0);
        assert_eq!(
            ConsensusStorePruner::seed_latest_epoch(&empty, "epoch_", "authority"),
            0
        );
        assert_eq!(
            ConsensusStorePruner::seed_latest_epoch(
                std::path::Path::new("/nonexistent/path/that/does/not/exist"),
                "",
                "consensus"
            ),
            0
        );

        // Consensus layout: bare numeric dirs, picks the max.
        let consensus_base = tempfile::tempdir().unwrap().keep();
        create_epoch_directories(&consensus_base, vec!["7", "42", "300", "other"]);
        assert_eq!(
            ConsensusStorePruner::seed_latest_epoch(&consensus_base, "", "consensus"),
            300
        );

        // Authority layout: `epoch_<N>` dirs, sibling `perpetual/` and other entries ignored.
        let authority_base = tempfile::tempdir().unwrap().keep();
        create_epoch_directories(
            &authority_base,
            vec!["epoch_1", "epoch_50", "epoch_302", "perpetual", "epoch_garbage"],
        );
        assert_eq!(
            ConsensusStorePruner::seed_latest_epoch(&authority_base, "epoch_", "authority"),
            302
        );
    }

    #[tokio::test]
    async fn test_remove_old_epoch_data_with_prefix() {
        telemetry_subscribers::init_for_testing();
        let metrics = Metrics::new(&Registry::new(), "authority");

        // The authority store layout has epoch dirs named `epoch_<N>` alongside a sibling
        // `perpetual/` directory that must never be deleted.
        let epoch_retention = 0;
        let current_epoch = 100;

        let base_directory = tempfile::tempdir().unwrap().keep();

        create_epoch_directories(
            &base_directory,
            vec![
                "epoch_97",
                "epoch_98",
                "epoch_99",
                "epoch_100",
                "perpetual",
                "other",
            ],
        );

        ConsensusStorePruner::prune_old_epoch_data(
            &base_directory,
            "epoch_",
            "authority",
            current_epoch,
            epoch_retention,
            &metrics,
        )
        .await;

        let epochs_left = read_epoch_directories(&base_directory, "epoch_");
        assert_eq!(epochs_left, vec![100]);

        // perpetual and other sibling dirs must survive.
        assert!(base_directory.join("perpetual").exists());
        assert!(base_directory.join("other").exists());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_consensus_store_pruner() {
        let epoch_retention = 1;
        let epoch_prune_period = std::time::Duration::from_millis(500);

        let base_directory = tempfile::tempdir().unwrap().keep();

        // We create some directories up to epoch 100
        create_epoch_directories(&base_directory, vec!["97", "98", "99", "100", "other"]);

        let pruner = ConsensusStorePruner::new(
            base_directory.clone(),
            epoch_retention,
            epoch_prune_period,
            &Registry::new(),
        );

        // We let the pruner run for a couple of times to prune the old directories. Since the default epoch of 0 is used no dirs should be pruned.
        sleep(3 * epoch_prune_period).await;

        // We expect the directories to be the same as before
        let epoch_dirs = read_epoch_directories(&base_directory, "");
        assert_eq!(epoch_dirs.len(), 4);

        // Then we update the epoch and instruct to prune for current epoch = 100
        pruner.prune(100).await;

        // We let the pruner run and check again the directories - no directories of epoch < 99 should be left
        sleep(2 * epoch_prune_period).await;

        let epoch_dirs = read_epoch_directories(&base_directory, "");
        assert_eq!(epoch_dirs.len(), 2);
        assert_eq!(epoch_dirs[0], 99);
        assert_eq!(epoch_dirs[1], 100);
    }

    fn create_epoch_directories(base_directory: &std::path::Path, epochs: Vec<&str>) {
        for epoch in epochs {
            let mut path = base_directory.to_path_buf();
            path.push(epoch);
            fs::create_dir(path).unwrap();
        }
    }

    fn read_epoch_directories(base_directory: &std::path::Path, prefix: &str) -> Vec<u64> {
        let files = fs::read_dir(base_directory).unwrap();

        let mut epochs = Vec::new();
        for file_res in files {
            let name = file_res.unwrap().file_name().to_str().unwrap().to_owned();
            if let Some(rest) = name.strip_prefix(prefix)
                && let Ok(file_epoch) = rest.parse::<u64>()
            {
                epochs.push(file_epoch);
            }
        }

        epochs.sort();
        epochs
    }
}
