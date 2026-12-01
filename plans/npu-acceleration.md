# NPU acceleration for vector indexing

**Proposal.** Prototype batched IVF centroid assignment on one Huawei Ascend
NPU. Use a shared, CPU-trained model and measure whether an index can be
built faster at the same recall. Keep placement in the distributed runner,
numerical work in an optional backend, and segment serialization and commit
in Lance. At `9da39dd1c` (workspace `16.0.0-beta.18`), the Python IVF training
helper accepts CUDA and MPS device strings. Its partition helper sets a CUDA
matrix multiplication option, and the Torch adapter converts Float64 to
Float32 on MPS. Make device selection and precision explicit in the Ascend
worker. The Torch assignment helpers read every row even when
`torch.distributed` is initialized, so the runner alone divides the rows.
The optional cuVS adapter passes a pinned snapshot to training and
encoding, then hands the resulting model and partition artifact to Lance for
whole-dataset V3 IVF-PQ finalization. [Source revision](docs/00-overview.md) · [Vector helpers](../python/python/lance/vector.py) · [Torch device handling](../python/python/lance/torch/__init__.py) · [cuVS adapter](../python/python/lance/cuvs.py) · [Distributed mode plan](distributed-mode.md)

## Qualify one worker

Pin the Ascend hardware, driver, firmware and Compute Architecture for Neural
Networks runtime together with PyTorch, TorchNPU, Python, Ray, Arrow and
Lance. Choose a [Python version supported by Lance](../python/pyproject.toml)
(3.11 or newer). Begin with one Ray task requesting `resources={"NPU": 1}`.
Check its assigned device with
`ASCEND_RT_VISIBLE_DEVICES` and complete a small tensor operation on that
device. An embedding-generation run can exercise the ingestion path. Report
its throughput separately from index build measurements. [Ray accelerator scheduling](https://docs.ray.io/en/latest/ray-core/scheduling/accelerators.html) · [Ascend runtime compatibility](https://github.com/Ascend/pytorch/blob/2abab4d362af564265203cb3170c0b0f1ad47770/COMPATIBILITY.en.md)

## Assign vectors to IVF centroids

1. Train centroids once and record the model digest, dimension, metric and
   source snapshot. Start with Float32 vectors and squared L2. Each worker
   scans its assigned fragments in bounded Arrow batches with row IDs.
2. Load preset centroids onto the assigned device once. Lance's Torch
   `KMeans.transform` can move centroids to the batch device on demand,
   so measure transfers across repeated calls. Stage the visible vectors in
   each batch, assign them to centroids and return a host batch of
   `row_id: uint64` and `partition: uint32`. Carry the scan's `_rowid`
   alongside each vector through filtering, slicing and device transfer.
   Test both physical and stable row IDs on a multi-fragment snapshot with
   deletions. Compare the returned IDs with those of the eligible vectors
   in the source scan. Bound transfers and hold the source buffers until
   asynchronous device reads finish. [Torch assignment](../python/python/lance/torch/kmeans.py)
3. Use Lance's native CPU assignment as the reference. For large Float32
   centroid tables it can use tiled matrix multiplication for L2 and Dot,
   with direct distance checks when rounding or overflow could change the
   winner. Match its choice for ties. Include near ties at large magnitudes,
   partial batches, nulls, non-finite values and duplicate centroids.
   Include a filtered NumPy batch with shape `(0, D)`. Lance's
   `vec_to_table` infers the vector width from the second axis. Verify
   that the worker emits zero assignments for it and that the next batch
   still uses dimension `D`. Check partition IDs row by row and verify
   that every eligible row has one assignment. [CPU assignment](../rust/lance-index/src/vector/kmeans/emeans/assign.rs) · [Vector conversion](../python/python/lance/vector.py)
4. Feed the verified assignments and original centroids to the existing
   builder through `precomputed_partition_dataset`. Build an `IVF_FLAT`
   segment, publish it with the native commit path, then reopen and query it
   in a CPU-only process. Extend the test to multiple fragment groups and a
   physical merge using the same model. For this Python IVF_FLAT path,
   write each worker's assignments as one fragment with one data file and
   measure the host memory used by the builder's row-ID lookup.
   [Python build inputs](../python/python/lance/dataset.py) · [Partition lookup](../rust/lance/src/index/vector/ivf.rs) · [Vector shuffle](../rust/lance/src/index/vector/builder.rs)

Before using Float16 or BFloat16, test a short final batch with a small
centroid table. With autocast off and at most 25 rows on each side, Lance's
Torch `argmin_l2` promotes matching half-precision inputs to Float32 on CPU
and CUDA and casts squared distances back to the input type. Check the
NPU's assignments and distance precision on both sides of that threshold.
[Torch distance kernels](../python/python/lance/torch/distance.py)

If PQ encoding moves to the NPU, run the first V3 `IVF_PQ` experiment on
one whole snapshot. Use `PartitionArtifactBuilder` to write the scan's
`_rowid`, `__ivf_part_id` and row-major `__pq_code` for every eligible
vector. For PQ4 the even subvector goes in the low nibble. Give each attempt
its own scratch directory and keep it through native finalization. Pass the
completed `precomputed_partition_artifact_uri`, exact centroids, metric and
codebook with `retrain=False`. Reopen the result on CPU and verify row
membership and recall. This artifact input is limited to whole-dataset
builds. The fragment-scoped IVF_FLAT experiment uses the assignment dataset
in step 4. [Artifact contract](../rust/lance/src/index/vector/partition_artifact.rs) · [Native build validation](../rust/lance/src/index/vector.rs)

## Follow the measured bottleneck

| Candidate | Experiment and correctness check |
| --- | --- |
| Sampled IVF training | Hold the sample, seed and algorithm fixed. Match the native sampler's exclusion of vectors masked by a null parent struct or containing a null element. Lance defaults to Lloyd and can use e-means for sampled L2 or cosine hierarchies above 256 partitions. Compare centroid updates with Lance's parallel Float64 accumulation. Record device precision, empty-cluster handling, convergence and recall before testing distributed reduction. [IVF training](docs/02-vector-indices.md#2-ivf--the-outer-partitioning) · [Training sampler](../rust/lance/src/index/vector/utils.rs) · [CPU recomputation benchmark](../rust/lance-index/benches/kmeans_recompute.rs) |
| PQ training and encoding | Reuse the same centroids and codebook across physically mergeable segments. Match the CPU's residuals for L2 and normalized cosine, raw vectors for Dot, and L2 subvector codeword selection. Compare unrefined Dot recall so exact reranking cannot hide an encoding error. [Model preparation](../python/python/lance/indices/builder.py) |
| Exact reranking | Batch query/candidate pairs and compare distances and ordering to CPU scoring for each supported metric. Vary candidate count to find when transfer overhead consumes the compute gain. |

Keep the prototype in an optional TorchNPU worker package. Inspect memory
estimation, precision controls and synchronization on that backend before
adding a user-facing device selector. If profiling justifies native kernels,
place the interface at the batch computation that actually moves to the
device. Keep the model and on-disk segment readable by existing CPU
implementations. A failed device batch discards the attempt's partial
output. If policy permits a CPU retry, give it a fresh attempt ID and record
the backend that produced the committed segment.

## Decision criteria

Run CPU and NPU builds on the same snapshot, centroids, batch sizes and
storage. Time the current native CPU build and the NPU build from input scan
through publication, including any pass that writes or reloads assignments
or PQ artifacts. If embeddings and wide payloads occupy separate storage
bases, use the same layout for both runs and report bytes read from each
base. Workers can reuse the primary configuration for bases on the same
storage authority. Supply independent `base_store_params` on each worker
for cross-store bases. [Projection across storage bases](../rust/lance/tests/repack_output_bases.rs) · [Storage resolution](../rust/lance-table-runtime/src/base.rs)

For the IVF-PQ comparison, time shared training separately,
give both builds the same centroids and codebook, and set `retrain=False`.
The native V3 CPU build then skips both training samples and reads the
source vectors for assignment and encoding. Give both workers the same host
memory limit. Below a 2 GiB cgroup limit the native builder reduces shuffle
and partition-build concurrency. Include skewed assignments so that the
largest partition exercises the streaming build or spill path. Record peak
local scratch usage as well as host and device memory. If benchmarking
native training as well, record whether IVF used streaming and how many
rows PQ sampled. Both can depend on available memory. [Native build stages](../rust/lance/src/index/vector/builder/pipeline.rs) · [Partition build limits](../rust/lance/src/index/vector/builder.rs)

Break out scheduling, conversion, host-to-device transfer, kernel execution,
synchronization, return transfer and writing. Report peak host/device memory,
transfer bytes and device utilization. Repeat with one device per worker
before taking multi-node measurements.

Use exact top-k on the pinned dataset as ground truth. Report recall@k for
the CPU-built and NPU-built indices under identical search options, plus
distance error and the CPU-only reopen result. The proposed promotion target
is at least **1.5× end-to-end speedup** on one representative workload and
at most **one percentage point** of absolute recall loss versus the CPU
build, with the workload's quality floor met. These are criteria for the
experiment. Record observed results by hardware and workload.
