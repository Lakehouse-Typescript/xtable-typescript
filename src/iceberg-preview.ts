/** A preview describes the current Iceberg target before any changes. */
export type IcebergPreviewState = { readonly dryRun: true } & (
  | { readonly targetState: 'missing'; readonly metadataLocation: undefined; readonly snapshotId: undefined }
  | { readonly targetState: 'existing'; readonly metadataLocation: string }
);

export function icebergPreviewState(metadataLocation: string | undefined): IcebergPreviewState {
  return metadataLocation === undefined
    ? { dryRun: true, targetState: 'missing', metadataLocation: undefined, snapshotId: undefined }
    : { dryRun: true, targetState: 'existing', metadataLocation };
}
