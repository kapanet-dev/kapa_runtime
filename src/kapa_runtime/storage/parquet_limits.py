# SPDX-License-Identifier: AGPL-3.0-only
"""Credential- and Hub-free advertised Parquet expansion checks."""


def check_expansion(metadata, *, rows=2_000_000, total_bytes=256 * 1024 * 1024,
                    group_bytes=32 * 1024 * 1024, column_bytes=16 * 1024 * 1024,
                    dictionary_bytes=8 * 1024 * 1024):
    def bounded(value, cap):
        if type(value) is not int or value < 0 or value > cap:
            raise ValueError('Parquet decoded limits exceeded')
    bounded(metadata.num_rows, rows)
    total = 0
    for index in range(metadata.num_row_groups):
        group = metadata.row_group(index)
        bounded(group.total_byte_size, group_bytes)
        columns = 0
        for column_index in range(group.num_columns):
            column = group.column(column_index)
            size = column.total_uncompressed_size
            bounded(size, column_bytes)
            columns += size
            if column.has_dictionary_page:
                bounded(size, dictionary_bytes)
                dictionary = column.dictionary_page_offset
                data = column.data_page_offset
                bounded(dictionary, 2**63 - 1)
                bounded(data - dictionary, dictionary_bytes)
        bounded(columns, group_bytes)
        total += max(group.total_byte_size, columns)
        bounded(total, total_bytes)
