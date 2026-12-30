from datetime import datetime, timezone
from io import BytesIO
from unittest.mock import MagicMock
from zipfile import ZipFile

import pytest

from ejp_xml_pipeline.find_manuscript_xml import (
    ZIP_TAIL_SIZE,
    find_manuscript_xml_files,
    is_file_name_for_manuscript,
    parse_args
)


XML_FILE_NAME_1 = 'eLife-RP-ADV-2026-113327.xml'
OTHER_XML_FILE_NAME_1 = 'eLife-RP-ADV-2026-100001.xml'

ZIP_KEY_1 = 'ejp_elife-rp_2026_09_24_13_00_00_2026_09_24_13_59_59.zip'
ZIP_KEY_2 = 'ejp_elife-rp_2026_09_25_04_00_00_2026_09_25_04_59_59.zip'

TIMESTAMP_1 = datetime(2026, 9, 24, tzinfo=timezone.utc)
TIMESTAMP_2 = datetime(2026, 9, 25, tzinfo=timezone.utc)


def _get_zip_bytes(content_by_file_name: dict) -> bytes:
    buffer = BytesIO()
    with ZipFile(buffer, 'w') as zip_file:
        for file_name, content in content_by_file_name.items():
            zip_file.writestr(file_name, content)
    return buffer.getvalue()


def _get_s3_client(objects: dict) -> MagicMock:
    def paginate(Bucket: str, Prefix: str):  # pylint: disable=invalid-name,unused-argument
        return [{}, {'Contents': [
            {'Key': key, 'LastModified': last_modified}
            for key, (last_modified, _) in objects.items()
            if key.startswith(Prefix)
        ]}]

    def get_object(Bucket: str, Key: str, Range: str = ''):
        # pylint: disable=invalid-name,unused-argument
        data = objects[Key][1]
        if Range:
            data = data[int(Range.removeprefix('bytes=')):]
        return {'Body': BytesIO(data)}

    s3_client = MagicMock(name='s3_client')
    s3_client.get_paginator.return_value.paginate.side_effect = paginate
    s3_client.get_object.side_effect = get_object
    return s3_client


def _find_keys_and_names(objects: dict, years=(2026,)) -> list:
    return [
        (xml_file.s3_zip.key, xml_file.xml_file_name)
        for xml_file in find_manuscript_xml_files(
            _get_s3_client(objects), 'bucket1', '113327', years
        )
    ]


class TestIsFileNameForManuscript:
    def test_should_match_manuscript_id(self):
        assert is_file_name_for_manuscript(XML_FILE_NAME_1, '113327')

    @pytest.mark.parametrize('manuscript_id', ['13327', '11332', '100001'])
    def test_should_not_match_other_or_partial_manuscript_id(self, manuscript_id: str):
        assert not is_file_name_for_manuscript(XML_FILE_NAME_1, manuscript_id)


class TestFindManuscriptXmlFiles:
    def test_should_return_matching_files_of_all_zips_oldest_first(self):
        zip_bytes = _get_zip_bytes({XML_FILE_NAME_1: 'x', OTHER_XML_FILE_NAME_1: 'x'})
        assert _find_keys_and_names({
            ZIP_KEY_2: (TIMESTAMP_2, zip_bytes),
            ZIP_KEY_1: (TIMESTAMP_1, zip_bytes)
        }) == [(ZIP_KEY_1, XML_FILE_NAME_1), (ZIP_KEY_2, XML_FILE_NAME_1)]

    def test_should_find_file_when_zip_is_larger_than_downloaded_tail(self):
        zip_bytes = _get_zip_bytes({XML_FILE_NAME_1: 'x' * ZIP_TAIL_SIZE * 2})
        assert _find_keys_and_names({
            ZIP_KEY_1: (TIMESTAMP_1, zip_bytes)
        }) == [(ZIP_KEY_1, XML_FILE_NAME_1)]

    def test_should_find_file_when_file_list_is_larger_than_downloaded_tail(self):
        zip_bytes = _get_zip_bytes({
            XML_FILE_NAME_1: 'x',
            **{f'other-{index}.xml': 'x' for index in range(1000)}
        })
        assert _find_keys_and_names({
            ZIP_KEY_1: (TIMESTAMP_1, zip_bytes)
        }) == [(ZIP_KEY_1, XML_FILE_NAME_1)]

    def test_should_ignore_other_years_and_people_zips(self):
        zip_bytes = _get_zip_bytes({XML_FILE_NAME_1: 'x'})
        assert not _find_keys_and_names({
            'ejp_elife-rp_2025_01_01.zip': (TIMESTAMP_1, zip_bytes),
            'ejp_elife-rp_people_2026_01_01.zip': (TIMESTAMP_1, zip_bytes)
        })

    def test_should_skip_invalid_zip(self):
        assert _find_keys_and_names({
            ZIP_KEY_1: (TIMESTAMP_1, b'not a zip'),
            ZIP_KEY_2: (TIMESTAMP_2, _get_zip_bytes({XML_FILE_NAME_1: 'x'}))
        }) == [(ZIP_KEY_2, XML_FILE_NAME_1)]


class TestParseArgs:
    def test_should_parse_multiple_years(self):
        args = parse_args(['--manuscript-id=113327', '--years', '2025', '2026'])
        assert args.manuscript_id == '113327'
        assert args.years == [2025, 2026]

    def test_should_reject_non_numeric_manuscript_id(self):
        with pytest.raises(SystemExit):
            parse_args(['--manuscript-id=abc'])
