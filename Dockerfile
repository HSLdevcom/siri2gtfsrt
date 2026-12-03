FROM python:3.14-alpine
MAINTAINER Reittiopas version: 0.1

ENV DIR_PATH=/opt/siri2gtfsrt
RUN mkdir -p ${DIR_PATH}
WORKDIR ${DIR_PATH}

COPY requirements.txt ${DIR_PATH}/
RUN pip install --no-cache-dir -r requirements.txt

ADD . ${DIR_PATH}

ENV FOLI_URL=http://data.foli.fi/siri/vm

ENV PORT=8080
EXPOSE ${PORT}

# The polling thread is started per process, so run a single worker
CMD gunicorn --bind 0.0.0.0:${PORT} --workers 1 --threads 4 siri2gtfsrt:app
