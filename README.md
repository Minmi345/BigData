# BigData
using hadoop and spark to preprocess and analyze data

## Get Started
Set up hadoop and spark. 

folder structure of hdfs:

user/

+-- hkr/

    |-- raw/

    |   |-- 2016/

    |   +-- 2026/

    |-- processed/

    |   |-- 2016/

    |   +-- 2026/

    +-- result/

to run spark:

spark-submit --master local[2] --conf spark.log.level=ERROR  preprocess.py

preprocess.py reads files from folder 2016 and makes a dataframe of records that are retrieved.


