coldsnap
--------

`coldsnap` is a command-line interface that uses the Amazon EBS direct APIs to upload and download snapshots.

It does not need to launch an EC2 instance or manage EBS volume attachments.
It can be used to simplify snapshot handling in an automated pipeline.

## Usage

### Credentials

Coldsnap uses the same credential mechanisms as the `aws cli`.
For example, if you have credentials in `~/.aws/credentials`, these will be used.
You can specify the name of the profile to be used by adding `--profile profile-name`.

You can also define environment variables, for example:

```
$ export AWS_ACCESS_KEY_ID=EXAMPLEAKIAIOSFODNN7
$ export AWS_SECRET_ACCESS_KEY=EXAMPLEKEYwJalrXUtnFEMI/K7MDENG/bPxRfiCY
$ export AWS_DEFAULT_REGION=us-west-2
```

If the name of a profile is provided, then it will be used.
If not, then the default behavior of the AWS Rust SDK credential provider will be used.
[Here] is the description of the default behavior.

[Here]: https://docs.rs/aws-config/latest/aws_config/default_provider/credentials/struct.DefaultCredentialsChain.html

### Upload

Upload a local file into an EBS snapshot:

```
$ coldsnap upload disk.img
```

If you want to wait for the uploaded snapshot to be in "available" state, add `--wait`:

```
$ coldsnap upload --wait disk.img
```

Alternately, you can use `coldsnap wait`, which offers more flexibility in terms of wait duration and behavior.

```
$ coldsnap wait snap-1234
```

If you want to add tags to the uploaded snapshot, add `--tag Key=k,Value=v` for each desired tag:

```
$ coldsnap upload snap-1234 --tag "Key=MyKeyName,Value=MyKeyValue" --tag "Key=MyOtherKeyName,Value=MyOtherKeyValue"
```

If you want to omit blocks of all zeroes when uploading a snapshot, add `--omit-zero-blocks`.
This was the historical behavior, but it is incompatible with encryption.
On any encrypted volume created from the snapshot, omitted blocks read back as unpredictable non-zero data, not zeroes.
That applies to snapshots encrypted at upload (with `--kms-key-id` or EBS encryption by default), and also to unencrypted snapshots or AMIs that are later copied or launched with encryption.
Applications that write zeroes to blocks will expect to read zeroes back, and for that to work, the blocks must be present in the snapshot.
If unsure, avoid using this option.
It cannot be combined with `--parent-snapshot-id`: blocks that are not uploaded to an incremental snapshot keep the parent snapshot's data instead of reading back as zeroes.

```
$ coldsnap upload disk.img --omit-zero-blocks
```

If you want to omit only blocks that were never written, add `--detect-holes` instead.
coldsnap omits a block only if it lies entirely in a filesystem hole and reads back as zeroes.
On Linux it finds holes with `FIEMAP`, so blocks explicitly written with zeroes, including regions zeroed with `fallocate --zero-range` or preallocated with `fallocate`, are uploaded; regions removed with `fallocate --punch-hole` are holes.
If the filesystem does not support `FIEMAP` (for example ZFS or tmpfs), coldsnap falls back to `SEEK_DATA`/`SEEK_HOLE`, which may report zero-range and preallocated regions as holes, and filesystems that store zero blocks as holes (such as ZFS with compression) report written zeroes as holes too.
Omitted blocks still read back as non-zero data on encrypted volumes, so this is only safe for encrypted use if nothing reads never-written regions of the image before writing them, which is typically true for filesystem free space.
This only helps if the file still has the sparseness it had when the image was created: decompressing it (for example with `lz4 -d`) or copying it with `cp --sparse=always` turns written zeroes into holes, and those blocks would then be omitted.
If the filesystem does not support hole detection, or the source is a block device, every block is uploaded.
`--detect-holes` cannot be combined with `--omit-zero-blocks` or `--parent-snapshot-id`.

```
$ coldsnap upload disk.img --detect-holes
```

If you want to encrypt with a specific KMS key when uploading a snapshot, add `--kms-key-id` and the desired ARN.

```
$ coldsnap upload disk.img --kms-key-id arn:aws:kms:us-west-2:444455556666:key/1a2b3c4d-5e6f-1a2b-3c4d-5e6f1a2b3c4d
```

### Download

Download an EBS snapshot into a local file:

```
$ coldsnap download snap-1234 disk.img
```

Run `coldsnap --help` to see more options.

## Installation

`coldsnap` can be installed using [`cargo`](https://rustup.rs/).

```
$ cargo install --locked coldsnap
```

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This project is licensed under the Apache-2.0 License.

