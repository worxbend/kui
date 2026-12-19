package kui.config.store

import kui.testkit.KuiSuite

/** That bad key material is refused with a message an operator can act on, and that no such message ever
  * quotes the material it is complaining about.
  *
  * The second half matters more than it looks. A "expected 32 bytes, got 'AAEC…'" message is how a key ends
  * up in a log aggregator that a hundred people can read.
  */
final class EncryptionKeyringSuite extends KuiSuite {

  private val validBase64 = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="

  private def why(result: Either[StoreError, ?]): String =
    result match {
      case Left(error) => error.message
      case Right(value) => fail(s"expected a rejection, got $value")
    }

  test("rejectsWrongKeyLength") {
    val sixteen = "AAECAwQFBgcICQoLDA0ODw=="
    val thirtyOne = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHg=="
    List(sixteen, thirtyOne).foreach { material =>
      val message = why(EncryptionKey.fromBase64("k1", material))
      assert(message.contains("32 bytes"), message)
      assert(!message.contains(material), message)
    }
  }

  test("rejectsBadBase64") {
    val message = why(EncryptionKey.fromBase64("k1", "not-base-64-!!!"))
    assert(message.contains("not valid base64"), message)
    assert(!message.contains("not-base-64-!!!"), message)
  }

  test("rejectsBadKeyId") {
    List("K1", "", "a" * 40, "k 1").foreach { id =>
      assert(EncryptionKey.fromBase64(id, validBase64).isLeft, s"expected the id '$id' to be rejected")
    }
  }

  test("rejectsActiveKeyIdNotPresent") {
    val k1 = EncryptionKey.fromBase64("k1", validBase64).fold(e => fail(e.message), identity)
    val message = why(EncryptionKeyring.of(List(k1), "k2"))
    assert(message.contains("k1"), message)
    assert(message.contains("k2"), message)
  }

  test("rejectsEmptyKeyring") {
    val message = why(EncryptionKeyring.of(Nil, "k1"))
    assert(message.contains("kui.store.encryptionKey"), message)
  }

  test("rejectsDuplicateKeyIdsWithoutLeakingMaterial") {
    val otherBase64 = "Hx4dHBsaGRgXFhUUExIREA8ODQwLCgkIBwYFBAMCAQA="
    val k1a = EncryptionKey.fromBase64("k1", validBase64).fold(e => fail(e.message), identity)
    val k1b = EncryptionKey.fromBase64("k1", otherBase64).fold(e => fail(e.message), identity)
    val k2a = EncryptionKey.fromBase64("k2", validBase64).fold(e => fail(e.message), identity)
    val k2b = EncryptionKey.fromBase64("k2", otherBase64).fold(e => fail(e.message), identity)

    EncryptionKeyring.of(List(k1a, k1b), "k1") match {
      case Left(err @ StoreError.InvalidKeyMaterial(keyId, _)) =>
        assertEquals(keyId, "k1")
        assert(err.message.contains("k1"), err.message)
        assert(!err.message.contains(validBase64), err.message)
        assert(!err.message.contains(otherBase64), err.message)
      case other => fail(s"expected InvalidKeyMaterial for duplicate active id, got $other")
    }

    EncryptionKeyring.of(List(k1a, k2a, k2b), "k1") match {
      case Left(err @ StoreError.InvalidKeyMaterial(keyId, _)) =>
        assertEquals(keyId, "k2")
        assert(err.message.contains("k2"), err.message)
      case other => fail(s"expected InvalidKeyMaterial for duplicate non-active id, got $other")
    }

    val multiMessage = why(EncryptionKeyring.of(List(k2a, k1a, k2b, k1b), "k1"))
    assert(multiMessage.contains("k1"), multiMessage)
    assert(multiMessage.contains("k2"), multiMessage)
    assert(!multiMessage.contains(validBase64), multiMessage)
    assert(!multiMessage.contains(otherBase64), multiMessage)
  }

  test("nothingLeaksThroughToString") {
    val k1 = EncryptionKey.fromBase64("k1", validBase64).fold(e => fail(e.message), identity)
    val keyring = EncryptionKeyring.of(List(k1), "k1").fold(e => fail(e.message), identity)
    assertEquals(k1.toString, "EncryptionKey(k1)")
    assertEquals(keyring.toString, "EncryptionKeyring(active=k1, 1 keys: k1)")
    assert(!keyring.toString.contains(validBase64))
  }
}
