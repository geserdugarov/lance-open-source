// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Private adapter for the distributed scan benchmark's projected, filtered reads.

use std::sync::Arc;

use arrow::pyarrow::PyArrowType;
use arrow_array::RecordBatchReader;
use datafusion::physical_plan::{ExecutionPlan, projection::ProjectionExec};
use lance::dataset::scanner::{DatasetRecordBatchStream, RowAddrTreeMap};
use lance::io::exec::filtered_read::{FilteredReadExec, FilteredReadPlan};
use lance::io::exec::filtered_read_proto::{
    filtered_read_exec_from_proto_v2, filtered_read_exec_to_proto_v2, plan_to_proto,
};
use lance::io::exec::project;
use lance_core::utils::address::RowAddress;
use lance_core::{Error, Result};
use lance_datafusion::exec::{
    ExecutionSummaryCounts, LanceExecutionOptions, collect_execution_metrics, execute_plan,
    get_session_context, get_task_context,
};
use lance_datafusion::pb::FilteredReadExecV2Proto;
use lance_datafusion::substrait::prune_schema_for_substrait;
use prost::Message;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use super::Scanner;
use crate::dataset::Dataset;
use crate::error::PythonErrorExt;
use crate::reader::LanceReader;
use crate::rt;

/// A task's fragment IDs and, for a planned split, its
/// `(fragment_id, row_offset, row_count)` slices.
type Scope = (Vec<u32>, Option<Vec<(u32, u64, u64)>>);
type PreparedTasks = (Vec<Vec<u8>>, usize, usize, usize);

async fn prepare_tasks(
    scanner: Arc<lance::dataset::scanner::Scanner>,
    scopes: Vec<Scope>,
) -> Result<PreparedTasks> {
    let physical = scanner.create_plan().await?;
    // The harness requests top-level columns with early materialization. A plain
    // projection can drop internal row IDs; the worker restores it by column name.
    let input = physical
        .downcast_ref::<ProjectionExec>()
        .map_or(&physical, ProjectionExec::input);
    let read = input.downcast_ref::<FilteredReadExec>().ok_or_else(|| {
        Error::not_supported(format!(
            "benchmark expected a filtered read, got {}",
            input.name()
        ))
    })?;
    let options = LanceExecutionOptions::default();
    let session = get_session_context(&options);
    let state = session.state();
    // Encode the shared read options once, before the unsplit selection is cached.
    let mut message = filtered_read_exec_to_proto_v2(read, &state).await?;
    let plan = read
        .get_or_create_plan(get_task_context(&session, &options)?)
        .await?;
    if plan.scan_range_after_filter.is_some() {
        return Err(Error::not_supported(
            "benchmark tasks cannot split a global scan range",
        ));
    }
    let schema = Arc::new(prune_schema_for_substrait(&read.dataset().schema().into()));
    let mut stats = ExecutionSummaryCounts::default();
    collect_execution_metrics(read, &mut stats);
    let searches = stats
        .all_counts
        .get("scalar_index_evaluations")
        .copied()
        .unwrap_or_default();
    let mut tasks = Vec::with_capacity(scopes.len());
    let mut selection_bytes = 0;
    for (fragments, slices) in scopes {
        let mut scope = RowAddrTreeMap::new();
        if let Some(slices) = slices {
            for (id, row_offset, row_count) in slices {
                let end = row_offset
                    .checked_add(row_count)
                    .filter(|end| {
                        *end <= RowAddress::FRAGMENT_SIZE && id != RowAddress::TOMBSTONE_FRAG
                    })
                    .ok_or_else(|| {
                        Error::invalid_input(format!(
                            "invalid physical slice: fragment_id={id}, \
                             row_offset={row_offset}, row_count={row_count}"
                        ))
                    })?;
                let base = u64::from(RowAddress::first_row(id));
                scope.insert_range(base + row_offset..base + end);
            }
        } else {
            for id in &fragments {
                scope.insert_fragment(*id);
            }
        }
        let rows = scope.intersection(&plan.rows);
        let filters = rows
            .iter()
            .filter_map(|(id, _)| plan.filters.get(id).map(|filter| (*id, filter.clone())))
            .collect();
        let split = plan_to_proto(
            &FilteredReadPlan {
                rows,
                filters,
                scan_range_after_filter: None,
            },
            &schema,
            &state,
        )?;
        selection_bytes += split.row_addr_tree_map.len();
        let read = message
            .read
            .as_mut()
            .ok_or_else(|| Error::internal("missing encoded read"))?;
        read.options
            .as_mut()
            .ok_or_else(|| Error::internal("missing encoded read options"))?
            .fragment_ids = fragments.into_iter().map(u64::from).collect();
        read.plan = Some(split);
        tasks.push(message.encode_to_vec());
    }
    Ok((tasks, searches, plan.filters.len(), selection_bytes))
}

#[pyfunction]
fn prepare<'py>(
    py: Python<'py>,
    scanner: &Scanner,
    scopes: Vec<Scope>,
) -> PyResult<(Vec<Bound<'py, PyBytes>>, usize, usize, usize)> {
    let (tasks, searches, residual_fragments, selection_bytes) = rt()
        .spawn(Some(py), prepare_tasks(scanner.scanner.clone(), scopes))?
        .infer_error()?;
    Ok((
        tasks.iter().map(|task| PyBytes::new(py, task)).collect(),
        searches,
        residual_fragments,
        selection_bytes,
    ))
}

#[pyfunction]
fn read_prepared(
    py: Python<'_>,
    dataset: &Dataset,
    task: &[u8],
    columns: Vec<String>,
    batch_size: usize,
    callback: Bound<'_, PyAny>,
) -> PyResult<PyArrowType<Box<dyn RecordBatchReader + Send>>> {
    let message = FilteredReadExecV2Proto::decode(task)
        .map_err(Error::from)
        .infer_error()?;
    let dataset = dataset.ds.clone();
    let options = LanceExecutionOptions {
        batch_size: Some(batch_size),
        execution_stats_callback: Some(Dataset::make_scan_stats_callback(callback)?),
        ..Default::default()
    };
    let reader = rt()
        .spawn(Some(py), async move {
            let state = get_session_context(&options).state();
            let read =
                filtered_read_exec_from_proto_v2(message, Some(dataset), None, &state).await?;
            let schema = read.schema();
            let mut physical: Arc<dyn ExecutionPlan> = Arc::new(read);
            if !columns.iter().eq(schema.fields().iter().map(|f| f.name())) {
                let indices = columns
                    .iter()
                    .map(|name| schema.index_of(name))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                physical = Arc::new(project(physical, &schema.project(&indices)?)?);
            }
            let stream = execute_plan(physical, options)?;
            Ok::<_, Error>(LanceReader::from_stream(DatasetRecordBatchStream::new(
                stream,
            )))
        })?
        .infer_error()?;
    Ok(PyArrowType(Box::new(reader)))
}

pub(crate) fn register(py: Python<'_>, parent: &Bound<'_, PyModule>) -> PyResult<()> {
    let module = PyModule::new(py, "_distributed_scan_bench")?;
    module.add_function(wrap_pyfunction!(prepare, &module)?)?;
    module.add_function(wrap_pyfunction!(read_prepared, &module)?)?;
    parent.add_submodule(&module)
}
