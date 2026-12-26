import type { ReactNode } from "react";

export interface Column<T> {
  title: string;
  /** Numbers are aligned to the right. */
  numeric?: boolean;
  className?: string;
  render: (row: T) => ReactNode;
}

interface Props<T> {
  caption: string;
  columns: Column<T>[];
  rows: T[];
  rowKey: (row: T) => string | number;
  rowClass?: (row: T) => string | undefined;
}

/**
 * On narrow screens the styles turn every row into a labelled block. That
 * drops the implicit table roles, so they are spelled out.
 */
export function Table<T>({ caption, columns, rows, rowKey, rowClass }: Props<T>) {
  return (
    <table role="table">
      <caption className="hidden">{caption}</caption>
      <thead role="rowgroup">
        <tr role="row">
          {columns.map((column) => (
            <th key={column.title} role="columnheader" scope="col" className={cellClass(column)}>
              {column.title}
            </th>
          ))}
        </tr>
      </thead>
      <tbody role="rowgroup">
        {rows.map((row) => (
          <tr key={rowKey(row)} role="row" className={rowClass?.(row)}>
            {columns.map((column) => (
              <td key={column.title} role="cell" data-label={column.title} className={cellClass(column)}>
                {column.render(row)}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function cellClass<T>(column: Column<T>): string | undefined {
  return [column.numeric && "numeric", column.className].filter(Boolean).join(" ") || undefined;
}
