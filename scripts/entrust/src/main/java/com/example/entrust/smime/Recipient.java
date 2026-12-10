package com.example.entrust.smime;

import iaik.x509.X509Certificate;

/** A resolved group member: their email address and validated Entrust encryption certificate. */
public final class Recipient {

    private final String dn;
    private final String email;
    private final X509Certificate encryptionCertificate;

    public Recipient(String dn, String email, X509Certificate encryptionCertificate) {
        this.dn = dn;
        this.email = email;
        this.encryptionCertificate = encryptionCertificate;
    }

    public String getDn() {
        return dn;
    }

    public String getEmail() {
        return email;
    }

    public X509Certificate getEncryptionCertificate() {
        return encryptionCertificate;
    }

    @Override
    public String toString() {
        return email + " <" + dn + ">";
    }
}
