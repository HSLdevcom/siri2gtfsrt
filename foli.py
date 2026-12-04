from datetime import datetime
import json
import logging
import pytz
from google.transit import gtfs_realtime_pb2

gtfs_timezone = pytz.timezone("Europe/Helsinki")


required_fields = ('monitored', 'recordedattime', 'originaimeddeparturetime', '__tripref', 'vehicleref',
                   'next_stoppointref', 'next_expectedarrivaltime', 'next_expecteddeparturetime')


def add_missing_estimates(vehicle):
    """Fills a missing next stop arrival or departure estimate from the other estimate or the aimed time."""
    if 'next_expectedarrivaltime' not in vehicle and 'next_aimedarrivaltime' in vehicle:
        if 'next_expecteddeparturetime' in vehicle and vehicle['next_expecteddeparturetime'] < vehicle['next_aimedarrivaltime']:
            vehicle['next_expectedarrivaltime'] = vehicle['next_expecteddeparturetime']
        else:
            vehicle['next_expectedarrivaltime'] = vehicle['next_aimedarrivaltime']
    if 'next_expecteddeparturetime' not in vehicle and 'next_aimeddeparturetime' in vehicle:
        if 'next_expectedarrivaltime' in vehicle and vehicle['next_expectedarrivaltime'] > vehicle['next_aimeddeparturetime']:
            vehicle['next_expecteddeparturetime'] = vehicle['next_expectedarrivaltime']
        else:
            vehicle['next_expecteddeparturetime'] = vehicle['next_aimeddeparturetime']


def vehicle_to_entity(i, vehicle):
    """Converts one SIRI vehicle to a GTFS-RT entity, or returns None when required fields are missing."""
    add_missing_estimates(vehicle)
    fields_not_found = [rf for rf in required_fields if rf not in vehicle]
    if fields_not_found:
        logging.debug("Fields missing from FOLI vehicle %s (%s)", i, ', '.join(fields_not_found))
        return None

    ent = gtfs_realtime_pb2.FeedEntity()
    ent.id = i

    ent.trip_update.timestamp = vehicle['recordedattime']

    start = datetime.fromtimestamp(vehicle['originaimeddeparturetime'], gtfs_timezone)
    ent.trip_update.trip.start_date = start.strftime('%Y%m%d')
    ent.trip_update.trip.trip_id = vehicle['__tripref']

    # vehicleref isn't user friendly, but the same numbers seem to exist from day to day
    ent.trip_update.vehicle.id = vehicle['vehicleref']
    # Ignore delay, as we have stoptime estimates

    # Estimates for the next stops
    stoptime = ent.trip_update.stop_time_update.add()
    stoptime.stop_id = vehicle['next_stoppointref']
    stoptime.arrival.time = vehicle['next_expectedarrivaltime']
    stoptime.departure.time = vehicle['next_expecteddeparturetime']

    # Data seems to always have next stop, sometimes more in onwardcalls
    for onwardcall in vehicle.get('onwardcalls', []):
        if 'stoppointref' in onwardcall and 'expecteddeparturetime' in onwardcall and 'expectedarrivaltime' in onwardcall:
            stoptime = ent.trip_update.stop_time_update.add()
            stoptime.stop_id = onwardcall['stoppointref']
            stoptime.arrival.time = onwardcall['expectedarrivaltime']
            stoptime.departure.time = onwardcall['expecteddeparturetime']

    return ent


def handle_journeys(raw):
    """Converts a FOLI SIRI vehicle monitoring response to a GTFS-RT feed.

    Raises when the response as a whole is unusable, so that the caller keeps the previous feed.
    A vehicle that cannot be converted is skipped without affecting the others.
    """
    data = json.loads(raw.decode('utf-8'))
    if data['status'] != "OK":
        raise ValueError("Foli status was not OK: %s" % data['status'])
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "1.0"
    msg.header.incrementality = msg.header.FULL_DATASET
    msg.header.timestamp = int(data['servertime'])

    incomplete = 0
    failed = 0
    for i, vehicle in data['result']['vehicles'].items():
        if 'monitored' not in vehicle or not vehicle['monitored']:
            continue
        try:
            ent = vehicle_to_entity(i, vehicle)
        except Exception:
            failed += 1
            logging.debug("Converting FOLI vehicle %s failed", i, exc_info=True)
            continue
        if ent is None:
            incomplete += 1
        else:
            msg.entity.append(ent)

    logging.info("Converted %d FOLI vehicles, skipped %d with missing fields and %d with errors",
                 len(msg.entity), incomplete, failed)
    if not msg.entity and (incomplete or failed):
        raise ValueError("No FOLI vehicle could be converted")
    return msg
