# deweypy

## Dewey Data Python Client

### Getting Started

To download your data using the Dewey Data Python Client, follow these steps in your command line or terminal:
1. **Install the client**

```bash
pip install deweypy
```

2. **Make a directory for your downloads**
```bash
mkdir dewey-downloads/
```

3. **Locate `FOLDER_ID`**

`FOLDER_ID` can be extracted from the end of the end of the API URL after `data/`

4. **Run client**
```bash
python -m deweypy --api-key <YOUR_API_KEY> speedy-download <FOLDER_ID>
```


#### A few notes...
- For now, please use the CLI to download data. This method is well tested; notebook support will be available soon.
- Increasing the number of workers for multi-threaded downloads yields diminishing returns, as API requests are limited both by our bucket’s rate limits and your own. We recommend the default of 8 workers, but you can override this with:
`--num-workers <INT>` following `speedy-download <FOLDER_ID>`.
- If your dataset is date-partitioned, you can limit the data processed by specifying partition boundaries at the end of your command:
```bash
--partition-key-before YYYY-MM-DD --partition-key-after YYYY-MM-DD
```
- `--partition-key-before` includes all partitions up to and including the given date.
- `--partition-key-after` includes all partitions from and including the given date onward.
- The `download` command (not `speedy-download`) saves every dataset into the same `dataset-slug` folder inside the download directory. If that folder already has a file with the same name as one of this dataset's files but a different size (or the listing gives no size to compare), the file is kept, reported, and the command exits with status 1. To keep both, download each dataset into its own directory: `python -m deweypy --download-directory <new folder> download <FOLDER_ID>`. To replace the existing files with this dataset's files, add `--replace-mismatched`. A file that matches the listed size counts as already downloaded and is skipped. This also holds when two `download` runs share the folder at the same time: a file the other run saves first is kept and reported in the same way (or counted as downloaded if it has the listed size), never replaced, unless `--replace-mismatched` or `--no-skip-existing` was given. On a drive without hard links (FAT or exFAT, some network shares) the file briefly appears empty while it is put in place, and a crash at that moment leaves the empty file, which the next run reports.
### Working with data post-download
For guidance on analyzing your downloaded data, check out the [provided notebook tutorial](https://github.com/Dewey-Data/deweypy/blob/main/notebook-examples/customized-monthly-patterns.ipynb). It demonstrates how to work with Polars, Pandas, and DuckDB, and includes methods for exporting data to Parquet format for more efficient downstream analysis.
