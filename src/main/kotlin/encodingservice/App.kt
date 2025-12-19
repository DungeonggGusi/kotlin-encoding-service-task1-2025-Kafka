package encodingservice

// Импорты для работы с файлами и кодировками
import org.mozilla.universalchardet.UniversalDetector
import java.io.File
import java.io.FileInputStream
import java.io.PrintStream
import java.nio.charset.Charset
import java.nio.file.Files
import java.nio.file.Paths
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import java.util.Properties

// Основная функция программы
fun main(args: Array<String>) {
    // Проверяем, передан ли аргумент с путем к файлу
    if (args.isEmpty()) {
        println("Использование: java -jar app.jar <путь_к_файлу>")
        return
    }

    // Получаем путь к файлу из аргументов
    val filePath = args[0]
    val file = File(filePath)

    // Проверяем, существует ли файл
    if (!file.exists()) {
        println("Файл не найден: $filePath")
        return
    }

    // Определяем кодировку файла
    val detectedEncoding = detectEncoding(file)
    // Выбираем кодировку для чтения
    val charset = if (detectedEncoding != null) {
        try {
            Charset.forName(detectedEncoding)
        } catch (e: Exception) {
            // Если не удалось, используем по умолчанию
            Charset.defaultCharset()
        }
    } else {
        Charset.defaultCharset()
    }

    // Создаем PrintStream для вывода в UTF-8, чтобы избежать искажений в консоли
    val ps = PrintStream(System.out, true, "UTF-8")
    ps.println("Обнаруженная кодировка: ${charset.name()}")

    // Читаем текст из файла
    val text = file.readText(charset)
    ps.println("Содержимое файла:")
    ps.println(text)

    // Сохраняем файл в кодировке win-1251
    val outputPath = filePath.replace(Regex("\\.[^.]+$"), "_win1251.txt")
    val win1251Charset = Charset.forName("windows-1251")
    Files.write(Paths.get(outputPath), text.toByteArray(win1251Charset))
    ps.println("Сохранено в: $outputPath в кодировке windows-1251")

    // Отправляем сообщение в Kafka
    sendToKafka(filePath, charset.name(), outputPath)
}

// Функция для отправки сообщения в Kafka
fun sendToKafka(originalPath: String, encoding: String, outputPath: String) {
    val props = Properties()
    props["bootstrap.servers"] = "localhost:9092"
    props["key.serializer"] = "org.apache.kafka.common.serialization.StringSerializer"
    props["value.serializer"] = "org.apache.kafka.common.serialization.StringSerializer"

    val producer = KafkaProducer<String, String>(props)
    val topic = "encoding-results"
    val message = "Файл обработан: $originalPath, кодировка: $encoding, сохранено в: $outputPath"

    try {
        val record = ProducerRecord<String, String>(topic, message)
        producer.send(record).get() // Синхронная отправка для простоты
        println("Сообщение отправлено в Kafka топик '$topic'")
    } catch (e: Exception) {
        println("Ошибка при отправке в Kafka: ${e.message}")
    } finally {
        producer.close()
    }
}

// Функция для определения кодировки файла
fun detectEncoding(file: File): String? {
    val detector = UniversalDetector(null)
    val buffer = ByteArray(4096)
    // Используем use для автоматического закрытия потока
    FileInputStream(file).use { fis ->
        var len: Int
        // Читаем файл по частям
        while (fis.read(buffer).also { len = it } > 0 && !detector.isDone) {
            detector.handleData(buffer, 0, len)
        }
    }
    detector.dataEnd()
    // Возвращаем обнаруженную кодировку
    return detector.detectedCharset
}