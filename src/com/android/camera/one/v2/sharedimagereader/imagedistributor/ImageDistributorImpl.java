/*
 * Copyright (C) 2014 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.android.camera.one.v2.sharedimagereader.imagedistributor;

import com.android.camera.async.BufferQueue;
import com.android.camera.async.BufferQueueController;
import com.android.camera.async.SafeCloseable;
import com.android.camera.debug.Log;
import com.android.camera.debug.Logger;
import com.android.camera.one.v2.camera2proxy.ImageProxy;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import javax.annotation.ParametersAreNonnullByDefault;
import javax.annotation.concurrent.GuardedBy;

/**
 * Distributes incoming images to output {@link BufferQueueController}s
 * according to their timestamp.
 */
@ParametersAreNonnullByDefault
class ImageDistributorImpl implements ImageDistributor, SafeCloseable {
    /**
     * Maximum number of unmatched images to hold in the pending queue before
     * forcing eviction.
     * <p>
     * Must be strictly less than the total TicketPool capacity (e.g. 13) to ensure
     * that Gralloc buffer pool is never completely exhausted. Keeping free buffers
     * allows the Camera HAL to continue streaming new frames, which is required
     * to trigger the eviction condition and prevent live preview freezing.
     * </p>
     */
    private static final int MAX_PENDING_IMAGES = 8;

    /**
     * An input timestamp stream and an output image stream to receive images
     * with timestamps which match those found in the input stream.
     */
    private static class DispatchRecord {
        public final BufferQueue<Long> timestampBufferQueue;
        public final BufferQueueController<ImageProxy> imageStream;

        private DispatchRecord(BufferQueue<Long> timestampBufferQueue,
                BufferQueueController<ImageProxy> imageStream) {
            this.timestampBufferQueue = timestampBufferQueue;
            this.imageStream = imageStream;
        }
    }

    private final Logger mLogger;

    /**
     * Contains pairs mapping {@link BufferQueue}s of timestamps of images to
     * the {@link BufferQueueController} to receive images with those
     * timestamps.
     */
    @GuardedBy("mDispatchTable")
    private final Set<DispatchRecord> mDispatchTable;

    private final Object mLock = new Object();
    @GuardedBy("mLock")
    private final List<ImageProxy> mPendingImages = new ArrayList<>();
    @GuardedBy("mLock")
    private long mLatestGlobalTimestamp = -1;
    @GuardedBy("mLock")
    private boolean mClosed = false;

    public ImageDistributorImpl(Logger.Factory logFactory) {
        mLogger = logFactory.create(new Log.Tag("ImgDistributorImpl"));
        mDispatchTable = new HashSet<>();
    }

    /**
     * Non-blocking callback invoked on Binder thread when timestamp metadata completes.
     *
     * @param timestamp The timestamp of the metadata update.
     */
    public void onTimestampAvailable(long timestamp) {
        synchronized (mLock) {
            mLatestGlobalTimestamp = Math.max(mLatestGlobalTimestamp, timestamp);
        }
        processPendingImages();
    }

    /**
     * Distributes the image to all added routes according to timestamp.
     * <p>
     * If interrupted, this will close the image and return.
     * </p>
     * It is assumed that incoming images will have unique, increasing
     * timestamps.
     *
     * @param image The image to distribute.
     */
    public void distributeImage(ImageProxy image) {
        synchronized (mLock) {
            if (mClosed) {
                image.close();
                return;
            }
            mPendingImages.add(image);
        }
        processPendingImages();
    }

    private void processPendingImages() {
        synchronized (mLock) {
            processPendingImagesLocked();
        }
    }

    @GuardedBy("mLock")
    private void processPendingImagesLocked() {
        // mDispatchTable may be modified in {@link #addRoute} while iterating,
        // so to avoid unnecessary locking, make a copy to iterate over.
        Set<DispatchRecord> recordsToProcess;
        synchronized (mDispatchTable) {
            recordsToProcess = new HashSet<>(mDispatchTable);
        }

        Set<DispatchRecord> deadRecords = new HashSet<>();
        for (DispatchRecord record : recordsToProcess) {
            // If either the input timestampBufferQueue or the output
            // imageStream is closed, then the route can be removed.
            if (record.timestampBufferQueue.isClosed() || record.imageStream.isClosed()) {
                deadRecords.add(record);
            }
        }
        if (!deadRecords.isEmpty()) {
            synchronized (mDispatchTable) {
                mDispatchTable.removeAll(deadRecords);
                recordsToProcess.removeAll(deadRecords);
            }
        }

        Iterator<ImageProxy> iterator = mPendingImages.iterator();
        while (iterator.hasNext()) {
            ImageProxy image = iterator.next();
            long timestamp = image.getTimestamp();

            // Wait to process image until global metadata has caught up to this image's timestamp,
            // unless pending images buffer exceeds fallback limit MAX_PENDING_IMAGES.
            if (timestamp > mLatestGlobalTimestamp
                    && mPendingImages.size() <= MAX_PENDING_IMAGES) {
                break;
            }

            List<DispatchRecord> matchedRecords = new ArrayList<>();
            List<BufferQueueController<ImageProxy>> streamsToReceiveImage = new ArrayList<>();
            boolean waitingForTimestamp = false;

            for (DispatchRecord dispatchRecord : recordsToProcess) {
                Long requestedImageTimestamp = dispatchRecord.timestampBufferQueue.peekNext();
                while (requestedImageTimestamp != null && requestedImageTimestamp < timestamp) {
                    // This branch should only run if there is an error in the
                    // camera framework/driver. (Technically, we could get here if
                    // an ImageStream was not registered with the ImageDistributor
                    // before the image arrived, or if the timestamp stream was not
                    // updated appropriately. Both of these conditions would be
                    // serious app-level bugs, however, and are less likely
                    // than a framework/driver error.)
                    // If the current image is newer than the image requested by a
                    // stream in the dispatch table, then the driver must have
                    // skipped the requested image.

                    mLogger.e(String.format("Image (%d) expected, but never received!  Instead, " +
                            "received (%d)!  This is likely a camera driver error.",
                            requestedImageTimestamp, timestamp), new RuntimeException());

                    // TODO There may be threads blocked, waiting to receive the
                    // requested image.
                    // This should propagate the absent-image through
                    // dispatchRecord.imageStream to avoid starvation.

                    dispatchRecord.timestampBufferQueue.discardNext();
                    requestedImageTimestamp = dispatchRecord.timestampBufferQueue.peekNext();
                }

                if (requestedImageTimestamp == null) {
                    if (!dispatchRecord.timestampBufferQueue.isClosed()) {
                        waitingForTimestamp = true;
                    }
                } else if (requestedImageTimestamp == timestamp) {
                    matchedRecords.add(dispatchRecord);
                    streamsToReceiveImage.add(dispatchRecord.imageStream);
                }
            }

            if (waitingForTimestamp && mPendingImages.size() <= MAX_PENDING_IMAGES) {
                // Wait to process this image until all timestamps are available
                // or the fallback limit is reached.
                break;
            }

            int count = streamsToReceiveImage.size();
            if (count > 0) {
                for (DispatchRecord matchedRecord : matchedRecords) {
                    matchedRecord.timestampBufferQueue.discardNext();
                }
                RefCountedImageProxy sharedImage = new RefCountedImageProxy(image, count);
                for (BufferQueueController<ImageProxy> outputStream : streamsToReceiveImage) {
                    ImageProxy singleCloseImage = new SingleCloseImageProxy(sharedImage);
                    try {
                        outputStream.update(singleCloseImage);
                    } catch (Exception e) {
                        mLogger.e("Failed to dispatch image to stream, closing single instance to "
                                + "balance refcount", e);
                        singleCloseImage.close();
                    }
                }
            } else {
                if (mPendingImages.size() > MAX_PENDING_IMAGES) {
                    mLogger.w(String.format("mPendingImages size (%d) exceeded MAX_PENDING_IMAGES "
                            + "(%d)! Forcibly discarding image (%d).",
                            mPendingImages.size(), MAX_PENDING_IMAGES, timestamp));
                }
                image.close();
            }
            iterator.remove();
        }
    }

    /**
     * Registers the given output image stream as a destination for images with
     * timestamps present in inputTimestampStream. Note that
     * inputTimestampStream is assumed to be synchronized with the global
     * timestamp stream such that it must always contain a timestamp for a
     * requested image before the global timestamp stream provides the timestamp
     * for the *next* image.
     *
     * @param inputTimestampBufferQueue A stream of timestamps of images to be
     *            routed to the given output stream. This should be closed by
     *            the producer when no more images are expected.
     * @param outputStream The image stream on which to add images.
     */
    @Override
    public void addRoute(BufferQueue<Long> inputTimestampBufferQueue,
            BufferQueueController<ImageProxy> outputStream) {
        synchronized (mDispatchTable) {
            mDispatchTable.add(new DispatchRecord(inputTimestampBufferQueue, outputStream));
        }
        processPendingImages();
    }

    @Override
    public void close() {
        List<ImageProxy> imagesToClose;
        synchronized (mLock) {
            if (mClosed) {
                return;
            }
            mClosed = true;
            imagesToClose = new ArrayList<>(mPendingImages);
            mPendingImages.clear();
        }
        for (ImageProxy image : imagesToClose) {
            image.close();
        }
    }
}
