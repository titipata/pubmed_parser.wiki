## Resources related to Pubmed Parser

Here, we include how to set up PySpark with Pubmed Parser and on how to download PubMed Open-Access (PubMed OA) and MEDLINE dataset:

- [Setup Spark 2.1](https://github.com/titipata/pubmed_parser/wiki/Setup-Spark-2.1)
- [Download and preprocess MEDLINE dataset](https://github.com/titipata/pubmed_parser/wiki/Download-and-preprocess-MEDLINE-dataset)
- [Download and preprocess Pubmed Open-Access Subset](https://github.com/titipata/pubmed_parser/wiki/Download-and-preprocess-Pubmed-Open-Access-dataset)
- [Download PubMed OA figures](https://github.com/titipata/pubmed_parser/wiki/Download-PubMed-OA-figures)

### Links to download Pubmed and MEDLINE dataset

Here are links for downloading PubMed OA and MEDLINE data

- PubMed Open-Access (OA) dataset is available at `http://www.ncbi.nlm.nih.gov/pmc/tools/ftp/`. Here is the [FTP link](ftp://ftp.ncbi.nlm.nih.gov/pub/pmc/) for downloading the bulk of dataset.
- the MEDLINE XMLs are available here `ftp://ftp.nlm.nih.gov/nlmdata/.medleasebaseline/gz/`
- the MEDLINE XMLs weekly updates are available here `ftp://ftp.nlm.nih.gov/nlmdata/.medlease/gz/`
- MEDLINE Document Type Definitions (DTDs) file is available at this [link](https://www.nlm.nih.gov/databases/dtd/). We can use it to see available tags from a given MEDLINE XML.

### PMC Copyright Notice

- Please see copyright notice when you scrape data from website [here](https://www.ncbi.nlm.nih.gov/pmc/about/copyright/#copy-PMC)

### Alternative implementation of MEDLINE parsers

- [MEDLINE Kung-Fu](http://fnl.es/medline-kung-fu.html) which uses [medic](https://github.com/fnl/medic) to parse MEDLINE to database 
- [MEDLINEXMLToJSON](https://github.com/ldbib/MEDLINEXMLToJSON) implemented in JavaScript
