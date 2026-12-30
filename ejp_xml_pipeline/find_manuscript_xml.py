"""
Finds all of the XML files for a manuscript, within the eJP zip files in S3.

Only the end of each zip file is downloaded, as that is where the list of files is.
"""
import argparse
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from io import BytesIO
from typing import Iterable, NamedTuple, Optional, Sequence
from zipfile import BadZipFile, ZipFile, ZipInfo

import boto3
from botocore.config import Config


LOGGER = logging.getLogger(__name__)

DEFAULT_BUCKET = 'elife-ejp-ftp-db-xml-dump'

# These do not match the "people" zip files, because they are followed by the year
MANUSCRIPT_ZIP_PREFIXES = ('ejp_elife-rp_', 'ejp_eLife_')

ZIP_TAIL_SIZE = 16 * 1024
MAX_WORKERS = 64


class S3Zip(NamedTuple):
    key: str
    last_modified: datetime


class ManuscriptXmlFile(NamedTuple):
    s3_zip: S3Zip
    xml_file_name: str
    xml_file_size: int


def is_file_name_for_manuscript(file_name: str, manuscript_id: str) -> bool:
    return bool(re.search(rf'(?<!\d){re.escape(manuscript_id)}(?!\d)', file_name))


def iter_s3_zip(s3_client, bucket: str, years: Iterable[int]) -> Iterable[S3Zip]:
    paginator = s3_client.get_paginator('list_objects_v2')
    for year in years:
        for prefix in MANUSCRIPT_ZIP_PREFIXES:
            for page in paginator.paginate(Bucket=bucket, Prefix=f'{prefix}{year}_'):
                for item in page.get('Contents', []):
                    if item['Key'].endswith('.zip'):
                        yield S3Zip(key=item['Key'], last_modified=item['LastModified'])


def get_zip_info_list(s3_client, bucket: str, key: str) -> Sequence[ZipInfo]:
    response = s3_client.get_object(Bucket=bucket, Key=key, Range=f'bytes=-{ZIP_TAIL_SIZE}')
    try:
        with ZipFile(BytesIO(response['Body'].read())) as zip_file:
            return zip_file.infolist()
    except BadZipFile:
        LOGGER.debug('list of files not within the end of the zip, reading all of it: %r', key)
    response = s3_client.get_object(Bucket=bucket, Key=key)
    with ZipFile(BytesIO(response['Body'].read())) as zip_file:
        return zip_file.infolist()


def find_manuscript_xml_files(
    s3_client,
    bucket: str,
    manuscript_id: str,
    years: Iterable[int]
) -> Sequence[ManuscriptXmlFile]:
    s3_zips = list(iter_s3_zip(s3_client, bucket, years))
    LOGGER.info('searching %d zip files', len(s3_zips))

    def find_in_zip(s3_zip: S3Zip) -> Sequence[ManuscriptXmlFile]:
        try:
            zip_info_list = get_zip_info_list(s3_client, bucket, s3_zip.key)
        except BadZipFile:
            LOGGER.warning('skipping invalid zip file: %r', s3_zip.key)
            return []
        return [
            ManuscriptXmlFile(s3_zip, zip_info.filename, zip_info.file_size)
            for zip_info in zip_info_list
            if is_file_name_for_manuscript(zip_info.filename, manuscript_id)
        ]

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        results = [
            xml_file
            for xml_files in executor.map(find_in_zip, s3_zips)
            for xml_file in xml_files
        ]
    return sorted(results, key=lambda xml_file: xml_file.s3_zip.last_modified)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Find all of the XML files for a manuscript, within the eJP zip files in S3'
    )
    parser.add_argument('--manuscript-id', required=True, help='e.g. 113327')
    parser.add_argument(
        '--years',
        type=int,
        nargs='+',
        default=[datetime.now(timezone.utc).year],
        help='Years of the zip files to search (default: current year)'
    )
    parser.add_argument('--bucket', default=DEFAULT_BUCKET)
    args = parser.parse_args(argv)
    if not args.manuscript_id.isdigit():
        parser.error('--manuscript-id must be a number, e.g. 113327')
    return args


def main(argv: Optional[Sequence[str]] = None):
    args = parse_args(argv)
    s3_client = boto3.client('s3', config=Config(
        max_pool_connections=MAX_WORKERS,
        retries={'max_attempts': 5, 'mode': 'standard'}
    ))
    LOGGER.info(
        'searching for manuscript %s in %s, years: %s',
        args.manuscript_id, args.bucket, args.years
    )
    xml_files = find_manuscript_xml_files(
        s3_client, args.bucket, args.manuscript_id, args.years
    )
    for xml_file in xml_files:
        print(
            xml_file.s3_zip.last_modified.isoformat(),
            f'{xml_file.s3_zip.key}/{xml_file.xml_file_name}',
            xml_file.xml_file_size,
            sep='\t'
        )
    LOGGER.info('found %d XML file(s)', len(xml_files))


if __name__ == '__main__':
    logging.basicConfig(level='INFO')
    main()
