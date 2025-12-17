FROM spark:3.5.1-scala2.12-java11-ubuntu

USER root

RUN set -ex; \
    apt-get update; \
    apt-get install -y python3 python3-pip; \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN pip install --upgrade pip

RUN pip install Django \
    matplotlib \
    nltk==3.8.1 \
    pandas \
    pymongo==3.12.1 \
    pyspark==3.5.1 \
    seaborn==0.13.2 \
#    kafka==1.3.5 \
    findspark \
    kafka-python

WORKDIR /home

RUN mkdir -p /home/work

VOLUME ["/home/work"]

CMD ["tail", "-f", "/dev/null"]