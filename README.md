# MedTrack Hospital Analytics

A Big Data Analytics case study that uses hospital admissions to answer operational questions with Apache Hadoop MapReduce, Apache Hive, and Apache Pig. The main analysis is the average length of stay per department (P2). P6 reproduces that analysis in Hive and Pig.

## Analyses

| Problem | Question | Saved output |
| --- | --- | --- |
| P1 | How many admissions did each department record? | [MapReduce output](results/mapreduce/result_p1.txt) |
| P2 | What was the average length of stay in each department? | [MapReduce output](results/mapreduce/result_p2.txt) |
| P3 | Which department recorded the most admissions in each month? | [MapReduce output](results/mapreduce/result_p3.txt) |
| P4 | Which department head oversaw the most admissions overall? | [MapReduce output](results/mapreduce/result_p4.txt) |
| P5 | How did total hospital admissions vary by month? | [MapReduce output](results/mapreduce/result_p5.txt) |
| P6 | Can Hive and Pig reproduce the P2 results? | [Hive output](results/hive/result_p6_hive.txt) · [Pig output](results/pig/result_p6_pig.txt) |

## Project layout

| Path | Contents |
| --- | --- |
| [data/](data/) | 273 admissions and 10 departments, linked by department code |
| [mapreduce/](mapreduce/) | Java driver, mapper, and reducer for P1–P5 |
| [hive/](hive/) | Hive query and Java UDF for calculating stay length |
| [pig/](pig/) | Pig Latin script for P6 in local mode |
| [jars/](jars/) | Original jars for the MapReduce job and Hive UDF |
| [results/](results/) | Saved output from the case study |

`admissions.csv` contains admission IDs, patient IDs, department codes, admission dates, and discharge dates. `departments.csv` contains department codes, names, and heads.

## How the average stay is calculated

The stay length is the discharge date minus the admission date, in days. Hadoop distributes `departments.csv` through the Distributed Cache. In `setup()`, each mapper loads the file into a Java `HashMap` keyed by department code and uses it to look up department details for each admission. The reducer averages the stay lengths for each department. The Hive query uses an RCFile department table and a Java UDF. The Pig script computes date differences, joins by department code, groups by department name, and averages the stays.

| Department | Average stay |
| --- | ---: |
| Cardiology | 4.66 days |
| Dermatology | 5.00 days |
| ENT | 4.05 days |

The three saved outputs agree to two decimal places across all 10 departments.

## Run the case study

Run the examples from the repository root in a Linux shell with Hadoop and HDFS configured. Install Hive or Pig for the corresponding P6 example. If you use a container, make the repository files available inside it before running these commands.

### Hadoop MapReduce

The driver expects the department lookup at `/medtrack/input/departments.csv` in HDFS. Pass the admissions CSV as the job input.

```bash
hdfs dfs -mkdir -p /medtrack/input
hdfs dfs -put data/admissions.csv data/departments.csv /medtrack/input/
hadoop jar jars/MedTrackAnalytics.jar MedTrackDriver \
  /medtrack/input/admissions.csv /medtrack/output/p2 P2
hdfs dfs -cat '/medtrack/output/p2/part-r-*'
```

Replace `P2` with `P1`, `P3`, `P4`, or `P5` to run another analysis. Use a fresh output directory for every run.

### Hive and Pig

The original Hive and Pig scripts refer to `/root/medtrack`. In the original container layout, stage the files there. In another environment, update the absolute paths in the scripts and the Hive setup below to match your local paths.

```bash
mkdir -p /root/medtrack
cp data/admissions.csv data/departments.csv jars/LengthOfStayUDF.jar /root/medtrack/
```

For Hive, create the database and tables in a fresh setup. Save the following as a Hive SQL file and run it with your Hive client.

```sql
CREATE DATABASE IF NOT EXISTS medtrack_db;
USE medtrack_db;

CREATE TABLE admissions (
    admission_id STRING,
    patient_id STRING,
    dept_code STRING,
    admit_date STRING,
    discharge_date STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
TBLPROPERTIES ('skip.header.line.count' = '1');

LOAD DATA LOCAL INPATH '/root/medtrack/admissions.csv' INTO TABLE admissions;

CREATE TABLE departments_csv (
    dept_code STRING,
    dept_name STRING,
    head_of_dept STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
TBLPROPERTIES ('skip.header.line.count' = '1');

LOAD DATA LOCAL INPATH '/root/medtrack/departments.csv' INTO TABLE departments_csv;

CREATE TABLE departments_rcfile (
    dept_code STRING,
    dept_name STRING,
    head_of_dept STRING
)
STORED AS RCFILE;

INSERT OVERWRITE TABLE departments_rcfile
SELECT dept_code, dept_name, head_of_dept FROM departments_csv;
```

Then run the saved query with `hive -f hive/medtrack_hive.sql`, or use `beeline -f hive/medtrack_hive.sql` with your HiveServer2 connection options. Run the Pig equivalent with `pig -x local pig/medtrack_stay_local.pig`.
