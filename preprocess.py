# for spark to be working: https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html
# https://spark.apache.org/docs/latest/quick-start.html
# https://pypi.org/project/warcio/

import io

from pyspark.sql import SparkSession
from warcio.archiveiterator import ArchiveIterator

from pyspark.sql.types import LongType, StringType, StructField, StructType
import traceback

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

#read one file through flatmap and sort it into WARC records
def parse_one_file(item):
    #item divides into [0] as a file path part, and [1] as a content
    file_path, content_bytes = item
    rows = []
    
    #since warc.wet.gz is binary, we read it as a binary stream
    with io.BytesIO(content_bytes) as stream:
        
        #reading binary file and dividing into recods
        for record in ArchiveIterator(stream):
    
            #do we even need this one?
            if record.rec_type == "conversion":
                #we get uri, date, block digest from headers here
                
                uri = record.rec_headers.get_header("WARC-Target-URI")
                date = record.rec_headers.get_header("WARC-Date")
                sha1 = record.rec_headers.get_header("WARC-Block-Digest")
                
                html_bytes = record.content_stream().read()
                rows.append((file_path, uri, date, sha1, len(html_bytes)))

    return rows
    

# changed from read text to binary, since warcio likes binary
data = spark.sparkContext.binaryFiles("hdfs:///user/hkr/raw/2016/")

#flatmap makes runs each file and makes all in RDD
parsed_records = data.flatMap(parse_one_file)

print("Number of files:", data.count())
print("Number of records:", parsed_records.count())

schema = StructType([
    StructField("file_path", StringType(), True),
    StructField("target_uri", StringType(), True),
    StructField("date", StringType(), True),
    StructField("block_digest", StringType(), True),
    StructField("html_byte_count", LongType(), True),
])

df = spark.createDataFrame(parsed_records, schema=schema)
df.show(5, truncate=False)

spark.stop()