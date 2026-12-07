// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! An object store that limits the maximum concurrency of the wrapped implementation

use crate::{
    BoxStream, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore, Path, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, Result, StreamExt, UploadPart,
    util::{OBJECT_STORE_COALESCE_PARALLEL, merge_ranges},
};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{FutureExt, Stream, TryStreamExt};
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Store wrapper that wraps an inner store and limits the maximum number of concurrent
/// object store operations. Where each call to an [`ObjectStore`] member function is
/// considered a single operation, even if it may result in more than one network call
///
/// The exception is [`ObjectStore::get_ranges`], whose default implementation issues
/// several requests concurrently. The ranges are split into the groups that the
/// default implementation fetches with one request each, and each group is passed
/// to the inner store's `get_ranges` under its own permit. One call can hold up to
/// 10 permits at a time, and an inner store that overrides `get_ranges` is called
/// once per group.
///
/// ```
/// # use object_store::memory::InMemory;
/// # use object_store::limit::LimitStore;
///
/// // Create an in-memory `ObjectStore` limited to 20 concurrent requests
/// let store = LimitStore::new(InMemory::new(), 20);
/// ```
///
#[derive(Debug)]
pub struct LimitStore<T: ObjectStore> {
    inner: Arc<T>,
    max_requests: usize,
    semaphore: Arc<Semaphore>,
}

impl<T: ObjectStore> LimitStore<T> {
    /// Create new limit store that will limit the maximum
    /// number of outstanding concurrent requests to
    /// `max_requests`
    pub fn new(inner: T, max_requests: usize) -> Self {
        Self {
            inner: Arc::new(inner),
            max_requests,
            semaphore: Arc::new(Semaphore::new(max_requests)),
        }
    }
}

impl<T: ObjectStore> std::fmt::Display for LimitStore<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LimitStore({}, {})", self.max_requests, self.inner)
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl<T: ObjectStore> ObjectStore for LimitStore<T> {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let _permit = self.semaphore.acquire().await.unwrap();
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(LimitUpload {
            semaphore: Arc::clone(&self.semaphore),
            upload,
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let permit = Arc::clone(&self.semaphore).acquire_owned().await.unwrap();
        let r = self.inner.get_opts(location, options).await?;
        Ok(permit_get_result(r, permit))
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        // The inner store may fetch several groups of nearby ranges concurrently, so
        // forwarding everything under one permit can exceed `max_requests`. Instead
        // forward each group that the default implementation would fetch with a
        // single request, under its own permit.
        let groups = merge_ranges(ranges, OBJECT_STORE_COALESCE_DEFAULT);
        if groups.len() <= 1 {
            let _permit = self.semaphore.acquire().await.unwrap();
            return self.inner.get_ranges(location, ranges).await;
        }

        let mut members = vec![vec![]; groups.len()];
        for (idx, range) in ranges.iter().enumerate() {
            let group = groups.partition_point(|g| g.start <= range.start) - 1;
            members[group].push(idx);
        }
        // Inverted ranges can leave a group without members
        members.retain(|m| !m.is_empty());

        let fetched: Vec<Vec<Bytes>> = futures_util::stream::iter(0..members.len())
            .map(|group| {
                let group_ranges: Vec<_> =
                    members[group].iter().map(|&i| ranges[i].clone()).collect();
                async move {
                    let _permit = self.semaphore.acquire().await.unwrap();
                    self.inner.get_ranges(location, &group_ranges).await
                }
            })
            .buffered(OBJECT_STORE_COALESCE_PARALLEL)
            .try_collect()
            .await?;

        let mut out = vec![Bytes::new(); ranges.len()];
        for (idx, bytes) in members.iter().zip(fetched) {
            if bytes.len() != idx.len() {
                return Err(crate::Error::Generic {
                    store: "LimitStore",
                    source: format!("expected {} ranges, got {}", idx.len(), bytes.len()).into(),
                });
            }
            for (&i, b) in idx.iter().zip(bytes) {
                out[i] = b;
            }
        }
        Ok(out)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = Arc::clone(&self.inner);
        let fut = Arc::clone(&self.semaphore)
            .acquire_owned()
            .map(move |permit| {
                let s = inner.delete_stream(locations);
                PermitWrapper::new(s, permit.unwrap())
            });
        fut.into_stream().flatten().boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let inner = Arc::clone(&self.inner);
        let fut = Arc::clone(&self.semaphore)
            .acquire_owned()
            .map(move |permit| {
                let s = inner.list(prefix.as_ref());
                PermitWrapper::new(s, permit.unwrap())
            });
        fut.into_stream().flatten().boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let offset = offset.clone();
        let inner = Arc::clone(&self.inner);
        let fut = Arc::clone(&self.semaphore)
            .acquire_owned()
            .map(move |permit| {
                let s = inner.list_with_offset(prefix.as_ref(), &offset);
                PermitWrapper::new(s, permit.unwrap())
            });
        fut.into_stream().flatten().boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let _permit = self.semaphore.acquire().await.unwrap();
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let _permit = self.semaphore.acquire().await.unwrap();
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let _permit = self.semaphore.acquire().await.unwrap();
        self.inner.rename_opts(from, to, options).await
    }
}

fn permit_get_result(r: GetResult, permit: OwnedSemaphorePermit) -> GetResult {
    let payload = match r.payload {
        #[cfg(all(feature = "fs", not(target_arch = "wasm32")))]
        v @ GetResultPayload::File(_, _) => v,
        GetResultPayload::Stream(s) => {
            GetResultPayload::Stream(PermitWrapper::new(s, permit).boxed())
        }
    };
    GetResult { payload, ..r }
}

/// Combines an [`OwnedSemaphorePermit`] with some other type
struct PermitWrapper<T> {
    inner: T,
    #[allow(dead_code)]
    permit: OwnedSemaphorePermit,
}

impl<T> PermitWrapper<T> {
    fn new(inner: T, permit: OwnedSemaphorePermit) -> Self {
        Self { inner, permit }
    }
}

impl<T: Stream + Unpin> Stream for PermitWrapper<T> {
    type Item = T::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// An [`MultipartUpload`] wrapper that limits the maximum number of concurrent requests
#[derive(Debug)]
pub struct LimitUpload {
    upload: Box<dyn MultipartUpload>,
    semaphore: Arc<Semaphore>,
}

impl LimitUpload {
    /// Create a new [`LimitUpload`] limiting `upload` to `max_concurrency` concurrent requests
    pub fn new(upload: Box<dyn MultipartUpload>, max_concurrency: usize) -> Self {
        Self {
            upload,
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
        }
    }
}

#[async_trait]
impl MultipartUpload for LimitUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let upload = self.upload.put_part(data);
        let s = Arc::clone(&self.semaphore);
        Box::pin(async move {
            let _permit = s.acquire().await.unwrap();
            upload.await
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let _permit = self.semaphore.acquire().await.unwrap();
        self.upload.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        let _permit = self.semaphore.acquire().await.unwrap();
        self.upload.abort().await
    }
}

#[cfg(test)]
mod tests {
    use crate::integration::*;
    use crate::limit::LimitStore;
    use crate::memory::InMemory;
    use crate::{
        BoxStream, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
        OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore, ObjectStoreExt, Path,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, coalesce_ranges,
    };
    use async_trait::async_trait;
    use bytes::Bytes;
    use futures_util::stream::StreamExt;
    use std::ops::Range;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn limit_test() {
        let max_requests = 10;
        let memory = InMemory::new();
        let integration = LimitStore::new(memory, max_requests);

        put_get_delete_list(&integration).await;
        get_opts(&integration).await;
        list_uses_directories_correctly(&integration).await;
        list_with_delimiter(&integration).await;
        rename_and_copy(&integration).await;
        stream_get(&integration).await;

        let mut streams = Vec::with_capacity(max_requests);
        for _ in 0..max_requests {
            let mut stream = integration.list(None).peekable();
            Pin::new(&mut stream).peek().await; // Ensure semaphore is acquired
            streams.push(stream);
        }

        let t = Duration::from_millis(20);

        // Expect to not be able to make another request
        let fut = integration.list(None).collect::<Vec<_>>();
        assert!(timeout(t, fut).await.is_err());

        // Drop one of the streams
        streams.pop();

        // Can now make another request
        integration.list(None).collect::<Vec<_>>().await;
    }

    /// Counts the `get_opts` calls in flight on the wrapped store
    #[derive(Debug, Default)]
    struct CountingStore {
        inner: InMemory,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        get_ranges_calls: AtomicUsize,
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore")
        }
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            let n = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(n, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
            let r = self.inner.get_opts(location, options).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            r
        }

        async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
            self.get_ranges_calls.fetch_add(1, Ordering::SeqCst);
            coalesce_ranges(
                ranges,
                |range| self.get_range(location, range),
                OBJECT_STORE_COALESCE_DEFAULT,
            )
            .await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn get_ranges_respects_limit() {
        let max_requests = 2;
        let store = LimitStore::new(CountingStore::default(), max_requests);

        // Ranges further apart than OBJECT_STORE_COALESCE_DEFAULT are fetched separately
        let stride = 2 * OBJECT_STORE_COALESCE_DEFAULT;
        let data: Vec<u8> = (0..8 * stride).map(|i| i as u8).collect();
        let location = Path::from("data");
        store.put(&location, data.clone().into()).await.unwrap();

        let ranges: Vec<_> = (0..8).map(|i| i * stride..i * stride + 10).collect();
        let fetched = store.get_ranges(&location, &ranges).await.unwrap();
        for (range, bytes) in ranges.iter().zip(fetched) {
            assert_eq!(bytes, data[range.start as usize..range.end as usize]);
        }

        let max_in_flight = store.inner.max_in_flight.load(Ordering::SeqCst);
        assert!(
            max_in_flight <= max_requests,
            "{max_in_flight} requests in flight, limit is {max_requests}"
        );

        // Ranges starting past the end of the object still error
        let ranges = [0..10, 9 * stride..9 * stride + 10];
        assert!(store.get_ranges(&location, &ranges).await.is_err());
        let ranges = [0..10, 8 * stride..8 * stride + 10];
        assert!(store.get_ranges(&location, &ranges).await.is_err());
    }

    #[tokio::test]
    async fn get_ranges_uses_inner_get_ranges() {
        let store = LimitStore::new(CountingStore::default(), 3);
        let stride = 2 * OBJECT_STORE_COALESCE_DEFAULT;
        let location = Path::from("data");
        let data: Vec<u8> = (0..4 * stride).map(|i| (i % 251) as u8).collect();
        store.put(&location, data.clone().into()).await.unwrap();

        // Two groups of nearby ranges, in no particular order
        let ranges = [
            3 * stride..3 * stride + 5,
            0..10,
            20..30,
            3 * stride + 9..3 * stride + 10,
        ];
        let fetched = store.get_ranges(&location, &ranges).await.unwrap();
        for (range, bytes) in ranges.iter().zip(fetched) {
            assert_eq!(bytes, data[range.start as usize..range.end as usize]);
        }
        assert_eq!(store.inner.get_ranges_calls.load(Ordering::SeqCst), 2);
    }
}
