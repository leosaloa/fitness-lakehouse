#!/bin/sh
set -eu
python -m pip install -r requirements.txt
mkdir -p .jars
cd .jars
base=https://repo.maven.apache.org/maven2/io/delta
for artifact in delta-spark_2.12 delta-storage
do
    curl -fsSL --retry 3 "$base/$artifact/3.3.1/$artifact-3.3.1.jar" -o "$artifact.jar"
done
sha256sum -c <<'SUMS'
91562c604eeac59b9548865a4e93d4bf9e70762dd97894e6820395c2d941f710  delta-spark_2.12.jar
5c2fd58a6530a57a0ed67e21cff5f90e2a3148a9cb1d8aac61dc670c4c402357  delta-storage.jar
SUMS
