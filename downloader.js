// downloader.js (FINAL VERSION - External Time Config)
const fs = require('fs/promises');
const path = require('path');
const { spawn, exec } = require('child_process');
const axios = require('axios');
const dayjs = require('dayjs');
const utc = require('dayjs/plugin/utc');
dayjs.extend(utc);

// --- KONFIGURASI ---
const CONFIG_FILE = 'config.json';
const STATE_FILE = 'state.json';

const SHOW_JAVA_LOGS = false;
const RETRY_LIMIT = 3;
const JAVA_STARTUP_TIMEOUT = 45000;
const DELAY_BETWEEN_CHUNKS_MS = 3000;
const INITIAL_RETRY_DELAY_MS = 5000;
const JOB_COMPLETION_TIMEOUT_MS = 45 * 60 * 1000;

/**
 * Fungsi untuk menunda eksekusi.
 */
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Fungsi untuk mematikan proses secara paksa di Windows.
 */
function killProcessTree(pid) {
  return new Promise((resolve) => {
    exec(`taskkill /PID ${pid} /F /T`, (error, stdout, stderr) => {
      if (error && !stderr.includes('not found')) {
        console.error(`Gagal menjalankan taskkill untuk PID ${pid}:`, stderr);
      }
      resolve();
    });
  });
}

/**
 * Fungsi ini menunggu seluruh pekerjaan Java selesai dan mengembalikan total record.
 */
function runJavaJobAndWaitForCompletion(workingDir, port, chunkEnd) {
  return new Promise((resolve, reject) => {
    let javaProcess;
    let finalRecordCount = 0;

    const jobTimeout = setTimeout(async () => {
      if (javaProcess) await killProcessTree(javaProcess.pid);
      reject(new Error(`Pekerjaan tidak selesai dalam ${JOB_COMPLETION_TIMEOUT_MS / 1000 / 60} menit.`));
    }, JOB_COMPLETION_TIMEOUT_MS);

    const startServerPromise = new Promise((resolveStart, rejectStart) => {
      javaProcess = spawn('cmd.exe', ['/c', 'run.bat'], { cwd: workingDir });

      const startupTimeout = setTimeout(async () => {
        await killProcessTree(javaProcess.pid);
        rejectStart(new Error(`Server Java tidak siap dalam ${JAVA_STARTUP_TIMEOUT / 1000} detik.`));
      }, JAVA_STARTUP_TIMEOUT);

      javaProcess.stdout.on('data', (data) => {
        const log = data.toString();
        if (SHOW_JAVA_LOGS) {
          console.log(`[${workingDir}-JAVA-LOG]: ${log.trim()}`);
        }
        if (log.includes('Tomcat started on port')) {
          clearTimeout(startupTimeout);
          resolveStart(javaProcess);
        }
      });

      javaProcess.stderr.on('data', (data) => {
        console.error(`[${workingDir}-JAVA-ERROR]: ${data.toString().trim()}`);
      });

      javaProcess.on('exit', (code) => {
        if (code !== 0 && code !== null) {
          clearTimeout(startupTimeout);
          rejectStart(new Error(`Proses Java berhenti prematur dengan kode error: ${code}`));
        }
      });
    });

    startServerPromise
      .then((process) => {
        console.log(`[${workingDir}] Server Java siap! (PID: ${process.pid}). Memulai download...`);
        axios.post(`http://127.0.0.1:${port}/v1/history`).catch(() => {});

        process.stdout.on('data', (data) => {
          const log = data.toString();
          if (log.includes('Success!') && log.includes('total records')) {
            const match = log.match(/Success! (\d+) total records/);
            if (match && match[1]) {
              const totalRecords = parseInt(match[1], 10);
              finalRecordCount = totalRecords;
              console.log(
                `[${workingDir}] 📈 Total records ter-download sejauh ini: ${totalRecords.toLocaleString('id-ID')}`
              );
            }
          }
          if (log.includes('Stop now')) {
            const match = log.match(/between startTime \d+ and endTime (\d+),/);
            if (match && match[1]) {
              const logEndTime = parseInt(match[1], 10);
              const targetEndTime = chunkEnd.unix();
              if (logEndTime >= targetEndTime) {
                clearTimeout(jobTimeout);
                resolve({ process, finalRecordCount });
              }
            }
          }
          if (log.includes('http code: 429') || log.includes('Exception') || log.includes('ERROR')) {
            if (!log.includes('APPLICATION FAILED TO START')) {
              clearTimeout(jobTimeout);
              reject(new Error('Terdeteksi error di log Java saat proses download.'));
            }
          }
        });
      })
      .catch((err) => {
        clearTimeout(jobTimeout);
        reject(err);
      });
  });
}

async function processSingleChunk(chunkStart, chunkEnd, workingDir, port) {
  const dateString = chunkStart.format('YYYY-MM-DD');
  const timeSlotString = `${chunkStart.format('HH')}-${chunkEnd.format('HH')}`;
  const chunkStartStr = chunkStart.format('YYYY-MM-DDTHH:mm:ss');
  const chunkEndStr = chunkEnd.format('YYYY-MM-DDTHH:mm:ss');

  let attempt = 0;
  while (attempt < RETRY_LIMIT) {
    attempt++;
    console.log(`\n[${workingDir}] Memproses interval: ${chunkStartStr} -> ${chunkEndStr} (Percobaan ke-${attempt})`);
    let javaProcess = null;
    let processPID = null;

    try {
      try {
        const files = await fs.readdir(workingDir);
        for (const file of files) {
          if (path.extname(file) === '.csv' && !file.startsWith('history-20')) {
            await fs.unlink(path.join(workingDir, file));
          }
        }
      } catch (e) {}

      const propertiesPath = path.join(workingDir, 'application.properties');
      let propertiesContent = await fs.readFile(propertiesPath, 'utf-8');
      propertiesContent = propertiesContent.replace(/startdate=.*/, `startdate=${chunkStartStr}`);
      propertiesContent = propertiesContent.replace(/enddate=.*/, `enddate=${chunkEndStr}`);
      await fs.writeFile(propertiesPath, propertiesContent);

      const { process, finalRecordCount } = await runJavaJobAndWaitForCompletion(workingDir, port, chunkEnd);
      javaProcess = process;
      processPID = javaProcess.pid;

      console.log(`[${workingDir}] ✔️  SUKSES: Interval ${chunkStartStr} selesai.`);

      const files = await fs.readdir(workingDir);
      for (const file of files) {
        if (path.extname(file) === '.csv' && !file.startsWith('history-20')) {
          const sourcePath = path.join(workingDir, file);
          const destinationPath = path.join(workingDir, `history-${dateString}_${timeSlotString}.csv`);
          await fs.rename(sourcePath, destinationPath);
          console.log(
            `[${workingDir}] 📁 Berhasil me-rename ${file} menjadi history-${dateString}_${timeSlotString}.csv`
          );
          break;
        }
      }
      return finalRecordCount;
    } catch (error) {
      console.error(`[${workingDir}] ❌ GAGAL: Error pada interval ${chunkStartStr}. Pesan: ${error.message}`);
      if (attempt >= RETRY_LIMIT) {
        console.error(
          `[${workingDir}] ❌ GAGAL TOTAL untuk interval ${chunkStartStr} setelah ${RETRY_LIMIT} percobaan.`
        );
        return false;
      } else {
        const retryDelay = INITIAL_RETRY_DELAY_MS * Math.pow(2, attempt - 1);
        console.log(`[${workingDir}] ⏳ Akan mencoba lagi dalam ${retryDelay / 1000} detik...`);
        await delay(retryDelay);
      }
    } finally {
      if (javaProcess) processPID = javaProcess.pid;
      if (processPID) {
        await killProcessTree(processPID);
      }
    }
  }
  return false;
}

async function dateRangeWorker({ startDate, endDate, startTime, workingDir, port }) {
  let tasks = [];
  try {
    const stateData = await fs.readFile(STATE_FILE, 'utf-8');
    tasks = JSON.parse(stateData).tasks.map((t) => dayjs(t));
    console.log(`[${workingDir}] 💾 Progres ditemukan! Melanjutkan dari ${tasks.length} interval yang tersisa.`);
  } catch (error) {
    console.log(`[${workingDir}] 🚀 Tidak ada progres tersimpan, memulai dari awal.`);
    let allTasks = [];
    let currentDate = dayjs(startDate);
    const finalDate = dayjs(endDate);
    while (currentDate.isBefore(finalDate) || currentDate.isSame(finalDate)) {
      for (let hour = 0; hour < 24; hour += 6) {
        allTasks.push(currentDate.hour(hour).minute(0).second(0));
      }
      currentDate = currentDate.add(1, 'day');
    }

    // ===== INI PERUBAHANNYA =====
    // Filter tugas berdasarkan startTime jika ada
    if (startTime) {
      const [startHour] = startTime.split(':').map(Number);
      const fullStartDateTime = dayjs(startDate).hour(startHour);
      tasks = allTasks.filter((task) => task.isAfter(fullStartDateTime) || task.isSame(fullStartDateTime));
      console.log(`Memulai dari waktu spesifik: ${startTime}. Melewatkan interval sebelumnya.`);
    } else {
      tasks = allTasks;
    }
    // ============================

    await fs.writeFile(STATE_FILE, JSON.stringify({ tasks: tasks.map((t) => t.toISOString()) }, null, 2));
  }

  let pass = 1;
  let dailyTotals = {};

  while (tasks.length > 0) {
    console.log(`\n======================================================`);
    console.log(`[${workingDir}] MEMULAI PROSES PASS KE-${pass} (${tasks.length} interval tersisa)`);
    console.log(`======================================================`);
    const failedTasks = [];
    const completedTasksInPass = {};
    tasks.sort((a, b) => a.unix() - b.unix());

    for (const chunkStart of tasks) {
      const currentTaskDate = chunkStart.format('YYYY-MM-DD');
      const chunkEnd = chunkStart.add(6, 'hour').subtract(1, 'second');
      const result = await processSingleChunk(chunkStart, chunkEnd, workingDir, port);
      if (typeof result === 'number') {
        dailyTotals[currentTaskDate] = (dailyTotals[currentTaskDate] || 0) + result;
        if (!completedTasksInPass[currentTaskDate]) completedTasksInPass[currentTaskDate] = [];
        completedTasksInPass[currentTaskDate].push(chunkStart.toISOString());
      } else {
        failedTasks.push(chunkStart);
      }

      const nextTask = tasks.find((t) => t.isAfter(chunkStart));
      const isLastChunkOfDayInThisPass = !nextTask || nextTask.format('YYYY-MM-DD') !== currentTaskDate;

      const allTasksForTodayInThisPass = tasks.filter((t) => t.format('YYYY-MM-DD') === currentTaskDate);
      const completedForToday = completedTasksInPass[currentTaskDate] || [];

      if (
        isLastChunkOfDayInThisPass &&
        allTasksForTodayInThisPass.length === completedForToday.length &&
        dailyTotals[currentTaskDate]
      ) {
        console.log(`\n------------------------------------------------------`);
        console.log(
          `[${workingDir}] 📊 TOTAL RECORDS UNTUK HARI ${currentTaskDate}: ${dailyTotals[
            currentTaskDate
          ].toLocaleString('id-ID')}`
        );
        console.log(`------------------------------------------------------`);
      }

      if (tasks.length > 1 && chunkStart !== tasks[tasks.length - 1]) {
        await delay(DELAY_BETWEEN_CHUNKS_MS);
      }
    }

    tasks = failedTasks;
    pass++;

    if (tasks.length > 0) {
      console.log(`[${workingDir}] 💾 Menyimpan progres... ${tasks.length} interval gagal dan akan diulang.`);
      await fs.writeFile(STATE_FILE, JSON.stringify({ tasks: tasks.map((t) => t.toISOString()) }, null, 2));
    } else {
      console.log(`[${workingDir}] ✅ Semua interval di pass ini berhasil.`);
      await fs.unlink(STATE_FILE).catch(() => {});
    }
  }

  console.log(`\n🎉 Semua tanggal dari ${startDate} hingga ${endDate} telah berhasil diproses.`);
}

/**
 * Fungsi utama.
 */
async function main() {
  try {
    console.log('--- MEMBACA KONFIGURASI DARI config.json ---');
    const configData = await fs.readFile(CONFIG_FILE, 'utf-8');
    const config = JSON.parse(configData);

    console.log(`Tanggal Mulai: ${config.startDate}, Waktu Mulai: ${config.startTime || '00:00'}`);
    console.log(`Tanggal Selesai: ${config.endDate}`);
    console.log(`Folder Kerja: ${config.workingDir}, Port: ${config.port}`);

    await dateRangeWorker(config);
    console.log('\n✅ --- SEMUA PROSES DOWNLOAD TELAH SELESAI --- ✅');
  } catch (error) {
    if (error.code === 'ENOENT') {
      console.error(
        `\n❌ --- ERROR: File konfigurasi '${CONFIG_FILE}' tidak ditemukan! Harap buat file tersebut terlebih dahulu. --- ❌`
      );
    } else {
      console.error('\n❌ --- TERJADI KESALAHAN PADA PROSES --- ❌', error);
    }
  }
}

main();
