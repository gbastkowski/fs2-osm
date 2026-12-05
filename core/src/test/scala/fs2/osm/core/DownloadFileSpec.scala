package fs2.osm
package core

import cats.effect.*
import cats.syntax.all.*
import fs2.*
import fs2.io.file.Files
import java.nio.charset.StandardCharsets
import sttp.client3.UriContext
import sttp.model.Uri
import weaver.*

/** The first two tests download from download.geofabrik.de and need network access. */
object DownloadFileSpec extends SimpleIOSuite {
  private val uri = uri"http://download.geofabrik.de/europe/germany/bremen-latest.osm.pbf"

  loggedTest("download and convert to entities") { logger =>
    for numberOfBlobs <- Downloader[IO](uri).compile.count
    yield expect(numberOfBlobs >= 244)
  }

  loggedTest("download to temp file") { logger =>
    for
      path <- Downloader.toFile[IO](uri)
      _    <- logger.debug(path.toString)
      size <- Files[IO].size(path)
      _    <- Files[IO].delete(path)
    yield expect(size > 1000000L)
  }

  test("reads a local file instead of downloading it") {
    val content = "not really a pbf".getBytes(StandardCharsets.UTF_8)
    for
      path  <- Files[IO].createTempFile
      _     <- Stream.emits(content).through(Files[IO].writeAll(path)).compile.drain
      bytes <- Downloader[IO](Uri.unsafeParse(s"file://$path")).compile.to(Array)
      _     <- Files[IO].delete(path)
    yield expect(bytes.sameElements(content))
  }
}
