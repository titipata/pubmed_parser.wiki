Download Pubmed Open-Access subset

```bash
wget ftp://ftp.ncbi.nlm.nih.gov/pub/pmc/oa_bulk/*.xml.tar.gz
```

Untar file to `data` folder

```bash
tar -xzf comm_use.A-B.xml.tar.gz --directory data/
```

Running parser in PySpark as follows

```python
import os
import pubmed_parser as pp
from pyspark.sql import Row

path_all = pp.list_xml_path('data/')
parse_results_rdd = pubmed_oa_rdd.map(lambda x: Row(file_name=os.path.basename(x), **pp.parse_pubmed_xml(x)))
pubmed_oa_df_sel = pubmed_oa_df[['full_title', 'abstract', 'doi', 
                                 'file_name', 'pmc', 'pmid', 
                                 'publication_year', 'publisher_id', 'journal', 'subjects']]
pubmed_oa_df_sel.write.parquet('pubmed_oa_sample.parquet')
```