/*
 * *****************************************************************************
 * Copyright (C) 2014-2026 Dennis Sheirer
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>
 * ****************************************************************************
 */

package io.github.dsheirer.module.survey;

import io.github.dsheirer.module.analyze.AnalysisSnapshot;
import io.github.dsheirer.module.analyze.AnalysisState;
import io.github.dsheirer.source.tuner.LoggingTunerErrorListener;
import io.github.dsheirer.source.tuner.channel.ChannelSpecification;
import io.github.dsheirer.source.tuner.channel.TunerChannel;
import io.github.dsheirer.source.tuner.test.TestTuner;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Survey engine tests: the tuner's reservation and frequency hold, how a survey ends, and writing the results from
 * several threads
 */
public class SurveyEngineTest
{
    private static final long CENTER = 460_000_000;

    @TempDir
    Path mFolder;

    private static SurveyConfiguration configuration()
    {
        SurveyConfiguration configuration = new SurveyConfiguration();
        configuration.setRunMode(SurveyConfiguration.RunMode.CONTINUOUS);
        configuration.setRanges(List.of(new SurveyConfiguration.FrequencyRange(CENTER - 1_000_000,
            CENTER + 1_000_000)));
        configuration.setKeepIdentifiedBaseband(false);
        configuration.setKeepUnknownBaseband(false);
        return configuration;
    }

    @Test
    void surveysTheTunerAndReleasesIt() throws Exception
    {
        TestTuner tuner = new TestTuner(new LoggingTunerErrorListener());
        SurveyModel model = SurveyModel.create(mFolder.resolve("survey"), configuration());
        SurveyEngine engine = new SurveyEngine(tuner, model);
        CountDownLatch ended = new CountDownLatch(1);
        AtomicBoolean runningWhenTold = new AtomicBoolean(true);
        engine.addCompletionListener(e -> {
            runningWhenTold.set(e.isRunning());
            ended.countDown();
        });

        try
        {
            engine.start();
            long deadline = System.currentTimeMillis() + 20_000;

            while(model.getResults().getEntries().isEmpty() && System.currentTimeMillis() < deadline)
            {
                Thread.sleep(100);
            }

            assertFalse(model.getResults().getEntries().isEmpty(), "found the test tone");
            assertEquals(SurveyEngine.RESERVATION, tuner.getReservation());
            assertTrue(tuner.getTunerController().isFrequencyHeld(), "channels can't move the window");
            assertEquals(CENTER, tuner.getTunerController().getFrequency());
        }
        finally
        {
            engine.stop();
        }

        assertTrue(ended.await(15, TimeUnit.SECONDS));
        assertFalse(runningWhenTold.get(), "not running when the listeners are told that the survey ended");
        assertFalse(tuner.isReserved());
        assertFalse(tuner.getTunerController().isFrequencyHeld());
        assertEquals(0, tuner.getChannelSourceManager().getTunerChannelCount());
        assertEquals(SurveyResults.State.STOPPED, SurveyResults.load(model.getResultsFile()).getState());
    }

    @Test
    void refusesATunerInUseAndReleasesTheReservation() throws Exception
    {
        TestTuner tuner = new TestTuner(new LoggingTunerErrorListener());
        assertNotNull(tuner.getChannelSourceManager().getSource(
            new TunerChannel(tuner.getTunerController().getFrequency() + 100_000, 12500),
            new ChannelSpecification(25000.0, 12500, 5750.0, 6500.0), "test"));
        SurveyModel model = SurveyModel.create(mFolder.resolve("busy"), configuration());
        SurveyEngine engine = new SurveyEngine(tuner, model);
        CountDownLatch ended = new CountDownLatch(1);
        engine.addCompletionListener(e -> ended.countDown());
        engine.start();

        assertTrue(ended.await(10, TimeUnit.SECONDS));
        assertEquals(SurveyResults.State.ERROR, model.getResults().getState());
        assertFalse(tuner.isReserved());
        assertEquals(1, tuner.getChannelSourceManager().getTunerChannelCount(), "the channel keeps running");
    }

    @Test
    void sourcesOnlyChannelsThatNeedNoRetune()
    {
        assertTrue(SurveyEngine.isSourceable(CENTER + 500_000, CENTER, 1_000_000, 5_000));
        assertFalse(SurveyEngine.isSourceable(CENTER + 995_000, CENTER, 1_000_000, 5_000), "upper edge");
        assertFalse(SurveyEngine.isSourceable(CENTER - 995_000, CENTER, 1_000_000, 5_000), "lower edge");
        assertFalse(SurveyEngine.isSourceable(CENTER + 10_000, CENTER, 1_000_000, 5_000), "center spike");
        assertTrue(SurveyEngine.isSourceable(CENTER, CENTER, 1_000_000, 0), "no center spike");
    }

    @Test
    void savesFromSeveralThreads() throws Exception
    {
        SurveyModel model = SurveyModel.create(mFolder.resolve("saves"), configuration());
        ExecutorService executor = Executors.newFixedThreadPool(8);

        try
        {
            List<Future<?>> futures = new ArrayList<>();

            for(int x = 0; x < 200; x++)
            {
                int index = x;
                futures.add(executor.submit(() -> {
                    model.addDetections(List.of(new BandActivityDetector.DetectedSignal(CENTER + index * 50_000L,
                        11000, 30, 20, 1.0)), CENTER, CENTER + 10_000_000, 1000, 1000);
                    model.save();
                }));
            }

            for(Future<?> future: futures)
            {
                future.get(30, TimeUnit.SECONDS);
            }
        }
        finally
        {
            executor.shutdownNow();
        }

        //The last write to finish has every entry: an older copy didn't replace it
        assertEquals(200, SurveyResults.load(model.getResultsFile()).getEntries().size());
    }

    private static AnalysisSnapshot snapshot(long channelFrequency)
    {
        return new AnalysisSnapshot(AnalysisState.COMPLETE, 10_000, 0.0, 9700.0, 27.0, List.of(), List.of(), null,
            channelFrequency);
    }

    @Test
    void neighboringSignalDoesNotReplaceAnEntry() throws Exception
    {
        //The signals of a survey whose weaker signal was analyzed as the stronger one, and merged into it, 26 times
        SurveyModel model = SurveyModel.create(mFolder.resolve("neighbors"), configuration());
        List<Integer> ids = model.addDetections(List.of(
            new BandActivityDetector.DetectedSignal(852_962_732, 10547, 26, 20, 1.0),
            new BandActivityDetector.DetectedSignal(852_975_000, 9692, 34, 30, 1.0),
            new BandActivityDetector.DetectedSignal(852_825_000, 9448, 35, 30, 1.0)),
            851_000_000, 853_000_000, 30_000, 1000);

        SurveyEntry weaker = model.getEntry(ids.get(0));
        assertEquals(6134.0, model.getSearchLimit(weaker), 1.0, "halfway to the neighbor");
        assertEquals(0.0, model.getSearchLimit(model.getEntry(ids.get(2))), "no neighbor");
        assertTrue(SurveyModel.isNeighbor(weaker, snapshot(852_975_000)));
        assertFalse(SurveyModel.isNeighbor(weaker, snapshot(852_962_500)));
    }

    @Test
    void warnsWhenTheTunerCantCoverTheRange()
    {
        List<SurveyConfiguration.FrequencyRange> ranges =
            List.of(new SurveyConfiguration.FrequencyRange(851_000_000, 860_000_000));

        assertNull(SurveyManager.getCoverageWarning(ranges, 3_180_000, 1_782_030_000));
        assertNull(SurveyManager.getCoverageWarning(ranges, 851_000_000, 860_000_000), "exactly covered");
        String warning = SurveyManager.getCoverageWarning(ranges, 3_180_000, 853_700_000);
        assertTrue(warning.contains("853.7 - 860.0 MHz"), warning);
        assertTrue(SurveyManager.getCoverageWarning(ranges, 855_400_000, 861_100_000).contains("851.0 - 855.4 MHz"));
        assertEquals(2, SurveyEngine.getUncovered(ranges, 852_000_000, 853_000_000).size(), "both ends");
        assertThrows(IllegalStateException.class,
            () -> SurveyManager.getCoverageWarning(ranges, 3_180_000, 800_000_000));
    }
}
