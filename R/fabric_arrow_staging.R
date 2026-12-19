# Arrow tables, schemas and struct arrays reserve [[ for data columns and
# fields. Look up the R6 binding directly so a column named "schema" or
# "Slice" can never be mistaken for metadata or a method.
.fabric_arrow_member <- function(object, name) {
  get(name, envir = object, inherits = FALSE)
}

# Change an Arrow field type while retaining metadata when the installed Arrow
# version exposes it. Arrow 9 rejects even an explicit metadata = NULL.
.fabric_arrow_field_type <- function(field, type) {
  arguments <- list(name = field[["name"]], type = type, nullable = field[["nullable"]])
  if (length(field[["metadata"]])) {
    arguments[["metadata"]] <- field[["metadata"]]
  }
  do.call(arrow::field, arguments)
}

# Prepare an R or Arrow object for one-pass Parquet serialization. Returns a
# RecordBatchReader so lazy Arrow inputs are never collected into an R object
.fabric_parquet_prepare_data <- function(data, caller, parquet = TRUE) {
  if (!requireNamespace("arrow", quietly = TRUE)) {
    .fabric_abort(
      paste0(caller, " requires the optional arrow package"),
      class = c("fabric_arrow_error", "fabric_error")
    )
  }

  value <- data
  if (inherits(value, "data.frame")) {
    unsupported <- vapply(
      value,
      function(column) {
        is.complex(column) ||
          inherits(column, "difftime") ||
          is.environment(column) ||
          is.function(column) ||
          is.language(column)
      },
      logical(1)
    )
    if (any(unsupported)) {
      .fabric_abort(paste0(
        "Unsupported column type in: ",
        paste(names(value)[unsupported], collapse = ", "),
        ". Complex and difftime columns need an explicit supported conversion"
      ))
    }
    value[] <- lapply(value, function(column) {
      if (is.factor(column)) as.character(column) else column
    })
  }

  reader <- tryCatch(
    arrow::as_record_batch_reader(value),
    error = function(error) {
      .fabric_abort(
        paste0(
          "data must be a data frame, tibble, Arrow Table, RecordBatch, ",
          "Dataset, Scanner, RecordBatchReader, arrow_dplyr_query, or ",
          "Arrow-compatible array stream"
        ),
        class = c("fabric_arrow_error", "fabric_error"),
        parent = error
      )
    }
  )
  schema <- try(reader[["schema"]], silent = TRUE)
  column_names <- if (inherits(schema, "try-error")) {
    character()
  } else {
    try(names(schema), silent = TRUE)
  }
  if (
    inherits(schema, "try-error") ||
      inherits(column_names, "try-error") ||
      !inherits(schema, "Schema")
  ) {
    .fabric_abort(
      "Could not inspect the supplied Arrow schema",
      class = c("fabric_arrow_error", "fabric_error")
    )
  }
  # Power BI encodes instants as date64. Parquet dates only retain whole days.
  # Leave date-only fields from other Arrow sources and native IPC streams alone.
  if (parquet && !is.null(attr(data, "fabric_dax_resource", exact = TRUE))) {
    fields <- .fabric_arrow_member(schema, "fields")
    instants <- vapply(fields, function(field) {
      type <- field[["type"]]
      if (inherits(type, "DictionaryType")) type <- type[["value_type"]]
      identical(type[["name"]], "date64")
    }, logical(1))
    if (any(instants)) {
      fields[instants] <- lapply(fields[instants], function(field) {
        .fabric_arrow_field_type(field, arrow::timestamp("ms", timezone = "UTC"))
      })
      metadata <- .fabric_arrow_member(schema, "metadata")
      schema <- .fabric_arrow_member(do.call(arrow::schema, fields), "WithMetadata")(metadata)
      reader <- .fabric_arrow_cast_reader(reader, schema)
    }
  }
  list(reader = reader, schema = schema, names = as.character(column_names))
}

# Arrow prints only the date for Power BI date64 fields. On Windows it can
# also require a time zone database just to print UTC. Format these columns
# from their epoch values and leave local times and other zones to Arrow.
.fabric_onelake_csv_reader <- function(prepared, dax) {
  reader <- prepared[["reader"]]
  windows <- .Platform[["OS.type"]] == "windows"
  if (!dax && !windows) return(reader)
  fields <- .fabric_arrow_member(prepared[["schema"]], "fields")
  instants <- lapply(fields, function(field) {
    type <- field[["type"]]
    if (inherits(type, "DictionaryType")) type <- type[["value_type"]]
    if (dax && identical(type[["name"]], "date64")) {
      return(arrow::timestamp("ms"))
    }
    if (windows && identical(type[["name"]], "timestamp") &&
        type[["timezone"]]() %in% c("UTC", "GMT", "Etc/UTC", "Etc/GMT")) {
      return(arrow::timestamp(type[["unit"]]()))
    }
    NULL
  })
  positions <- which(!vapply(instants, is.null, logical(1)))
  if (!length(positions)) return(reader)

  for (i in positions) {
    fields[[i]] <- .fabric_arrow_field_type(fields[[i]], arrow::utf8())
  }
  utc <- arrow::Scalar[["create"]]("Z")
  empty <- arrow::Scalar[["create"]]("")
  arrow::as_record_batch_reader(function() {
    batch <- reader[["read_next_batch"]]()
    if (is.null(batch)) return(NULL)
    for (i in positions) {
      text <- batch[[i]][["cast"]](instants[[i]])[["cast"]](arrow::utf8())
      text <- arrow::call_function("binary_join_element_wise", text, utc, empty)
      batch <- .fabric_arrow_member(batch, "SetColumn")(i - 1L, fields[[i]], text)
    }
    batch
  }, schema = do.call(arrow::schema, fields))
}

# Apply the storage schema one batch at a time, including on lazy inputs.
.fabric_arrow_cast_reader <- function(reader, schema) {
  force(reader)
  force(schema)
  list(read_next_batch = function() {
    batch <- reader[["read_next_batch"]]()
    if (is.null(batch)) NULL else .fabric_arrow_member(batch, "cast")(schema)
  })
}

# Stream prepared record batches into one Parquet file. Returns exact row and
# byte counts while keeping memory bounded by Arrow's current record batch
.fabric_parquet_write_stream <- function(
  prepared,
  path,
  compression,
  caller,
  error_class
) {
  output <- NULL
  writer <- NULL
  writer_closed <- FALSE
  output_closed <- FALSE
  on.exit(
    {
      if (!is.null(writer) && !writer_closed) {
        try(writer[["Close"]](), silent = TRUE)
      }
      if (!is.null(output) && !output_closed) {
        try(output[["close"]](), silent = TRUE)
      }
    },
    add = TRUE
  )

  tryCatch(
    {
      properties <- arrow::ParquetWriterProperties[["create"]](
        column_names = prepared[["names"]],
        compression = compression
      )
      output <- arrow::FileOutputStream[["create"]](path)
      writer <- arrow::ParquetFileWriter[["create"]](
        prepared[["schema"]],
        output,
        properties
      )
      rows <- 0
      repeat {
        batch <- prepared[["reader"]][["read_next_batch"]]()
        if (is.null(batch)) {
          break
        }
        batch_rows <- as.numeric(nrow(batch))
        if (
          length(batch_rows) != 1L ||
            is.na(batch_rows) ||
            !is.finite(batch_rows) ||
            batch_rows < 0
        ) {
          .fabric_abort("Arrow returned an invalid record-batch row count")
        }
        if (batch_rows > 0) {
          writer[["WriteTable"]](
            arrow::Table[["create"]](batch),
            chunk_size = as.integer(min(batch_rows, 1024^2))
          )
        }
        rows <- rows + batch_rows
      }
      writer[["Close"]]()
      writer_closed <- TRUE
      output[["close"]]()
      output_closed <- TRUE
      bytes <- file.info(path)[["size"]]
      if (
        length(bytes) != 1L ||
          is.na(bytes) ||
          !is.finite(bytes) ||
          bytes < 0
      ) {
        .fabric_abort("Arrow did not create a readable Parquet file")
      }
      list(
        path = path,
        rows = as.numeric(rows),
        bytes = as.numeric(bytes),
        names = prepared[["names"]]
      )
    },
    error = function(error) {
      .fabric_abort(
        paste0("Could not serialize `data` to Parquet for ", caller),
        class = unique(c(error_class, "fabric_arrow_error", "fabric_error")),
        parent = error
      )
    }
  )
}

# Stream prepared record batches into a directory of bounded Parquet files
# The byte target is soft because the active row group is completed before a
# file rotates; max_rows_per_file provides an exact deterministic boundary
.fabric_parquet_write_dataset <- function(
  prepared,
  directory,
  compression,
  target_file_size,
  max_rows_per_file = NULL,
  max_files = 10000L,
  caller,
  error_class
) {
  .fabric_parquet_positive_whole(
    target_file_size,
    "target_file_size"
  )
  .fabric_parquet_positive_whole(
    max_rows_per_file,
    "max_rows_per_file",
    allow_null = TRUE
  )
  .fabric_parquet_positive_whole(max_files, "max_files")
  if (!dir.exists(directory) && !dir.create(directory, recursive = TRUE)) {
    .fabric_abort("Could not create the local Parquet staging directory")
  }
  if (!dir.exists(directory)) {
    .fabric_abort("Local Parquet staging path is not a directory")
  }

  output <- NULL
  writer <- NULL
  current_path <- NULL
  current_rows <- 0
  paths <- character()
  created_paths <- character()
  rows_per_file <- numeric()
  bytes_per_file <- numeric()
  buffer_bytes_per_file <- numeric()
  current_buffer_bytes <- 0
  complete <- FALSE
  on.exit(
    {
      if (!is.null(writer)) {
        try(writer[["Close"]](), silent = TRUE)
      }
      if (!is.null(output)) {
        try(output[["close"]](), silent = TRUE)
      }
      if (!complete) {
        unlink(created_paths, force = TRUE)
      }
    },
    add = TRUE
  )

  tryCatch(
    {
      properties <- arrow::ParquetWriterProperties[["create"]](
        column_names = prepared[["names"]],
        compression = compression
      )
      open_file <- function() {
        file_index <- length(paths) + 1L
        if (file_index > max_files) {
          .fabric_abort(sprintf(
            paste0(
              "Parquet staging requires more than the allowed %d files; ",
              "increase target_file_size or max_rows_per_file"
            ),
            as.integer(max_files)
          ))
        }
        current_path <<- file.path(
          directory,
          sprintf("part-%05d.parquet", file_index)
        )
        if (file.exists(current_path)) {
          .fabric_abort(
            "Parquet staging would overwrite an existing local file"
          )
        }
        output <<- arrow::FileOutputStream[["create"]](current_path)
        created_paths <<- c(created_paths, current_path)
        writer <<- arrow::ParquetFileWriter[["create"]](
          prepared[["schema"]],
          output,
          properties
        )
        current_rows <<- 0
        current_buffer_bytes <<- 0
      }
      close_file <- function() {
        writer[["Close"]]()
        writer <<- NULL
        output[["close"]]()
        output <<- NULL
        bytes <- file.info(current_path)[["size"]]
        if (
          length(bytes) != 1L ||
            is.na(bytes) ||
            !is.finite(bytes) ||
            bytes < 0
        ) {
          .fabric_abort("Arrow did not create a readable Parquet part")
        }
        paths <<- c(paths, current_path)
        rows_per_file <<- c(rows_per_file, current_rows)
        bytes_per_file <<- c(bytes_per_file, as.numeric(bytes))
        buffer_bytes_per_file <<- c(
          buffer_bytes_per_file,
          current_buffer_bytes
        )
        current_path <<- NULL
        current_rows <<- 0
        current_buffer_bytes <<- 0
      }

      total_rows <- 0
      repeat {
        batch <- prepared[["reader"]][["read_next_batch"]]()
        if (is.null(batch)) {
          break
        }
        batch_rows <- as.numeric(nrow(batch))
        if (
          length(batch_rows) != 1L ||
            is.na(batch_rows) ||
            !is.finite(batch_rows) ||
            batch_rows < 0
        ) {
          .fabric_abort("Arrow returned an invalid record-batch row count")
        }
        offset <- 0
        while (offset < batch_rows) {
          if (is.null(writer)) {
            open_file()
          }
          row_limit <- if (is.null(max_rows_per_file)) {
            Inf
          } else {
            max_rows_per_file - current_rows
          }
          take <- min(
            batch_rows - offset,
            row_limit,
            65536
          )
          if (!is.finite(take) || take < 1) {
            close_file()
            next
          }
          piece <- .fabric_arrow_member(batch, "Slice")(as.numeric(offset), as.numeric(take))
          writer[["WriteTable"]](
            arrow::Table[["create"]](piece),
            chunk_size = as.integer(take)
          )
          piece_bytes <- as.numeric(.fabric_arrow_member(piece, "nbytes")())
          if (
            length(piece_bytes) != 1L ||
              is.na(piece_bytes) ||
              !is.finite(piece_bytes) ||
              piece_bytes < 0
          ) {
            .fabric_abort("Arrow returned an invalid record-batch byte size")
          }
          current_rows <- current_rows + take
          current_buffer_bytes <- current_buffer_bytes + piece_bytes
          total_rows <- total_rows + take
          offset <- offset + take
          current_size <- as.numeric(output[["tell"]]())
          rotate <- current_size >= target_file_size ||
            (!is.null(max_rows_per_file) &&
              current_rows >= max_rows_per_file)
          if (rotate) {
            close_file()
          }
        }
      }
      if (is.null(writer) && !length(paths)) {
        open_file()
      }
      if (!is.null(writer)) {
        close_file()
      }
      complete <- TRUE
      list(
        paths = paths,
        rows = as.numeric(total_rows),
        rows_per_file = rows_per_file,
        bytes = bytes_per_file,
        total_bytes = sum(bytes_per_file),
        buffer_bytes = buffer_bytes_per_file,
        total_buffer_bytes = sum(buffer_bytes_per_file),
        file_count = length(paths),
        names = prepared[["names"]]
      )
    },
    error = function(error) {
      .fabric_abort(
        paste0("Could not serialize data to partitioned Parquet for ", caller),
        class = unique(c(error_class, "fabric_arrow_error", "fabric_error")),
        parent = error
      )
    }
  )
}

.fabric_parquet_positive_whole <- function(
  value,
  name,
  allow_null = FALSE
) {
  if (is.null(value) && allow_null) {
    return(invisible(value))
  }
  if (
    !is.numeric(value) ||
      length(value) != 1L ||
      is.na(value) ||
      !is.finite(value) ||
      value < 1 ||
      value != floor(value)
  ) {
    .fabric_abort(paste0(
      name,
      " must be ",
      if (allow_null) "NULL or " else "",
      "one positive whole number"
    ))
  }
  invisible(value)
}

# Require a usable Parquet identity-mapping schema without imposing a
# destination-specific naming grammar
.fabric_parquet_column_names <- function(value) {
  if (!length(value)) {
    .fabric_abort("data must contain at least one column")
  }
  if (anyNA(value) || !all(nzchar(value))) {
    .fabric_abort("data column names must be non-empty")
  }
  if (anyDuplicated(value)) {
    .fabric_abort("data column names must be unique")
  }
  invisible(value)
}
